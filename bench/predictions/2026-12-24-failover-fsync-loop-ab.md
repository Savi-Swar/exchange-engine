# Failover row again: fsync on the Raft loop against fsync off it, paired per runner (prediction)

Written 2026-12-24, before any run of this design. Frozen once pushed: corrections go in a
dated addendum or in the outcome. The earlier failover predictions and their results
(`2026-12-21-failover.md`, run 50874261080; `2026-12-21-failover-stale-tcp.md`, run 50984031518) stay as written. This run is scored against this file only, by
`scripts/failover_ab_score.py`.

## What is being decided

The row reads: kill to the next accepted order, 3 x 1,000 kills on Actions, target every one
under 100 ms, with fsync on. On `3d87352` (2026-12-22) it was not met: 2,986 of 3,000. This
run measures two arms on the same runners:

- **sync**: current main. fsync on the Raft loop (`--raft-fsync`), v2 Raft files (the
  server's default since #173). This gives the dated current-main result.
- **async**: the same build with `--raft-fsync-async`. The loop writes appended entries, and
  the store's `LogSyncer` thread fdatasyncs them, so heartbeats, pre-votes and votes keep
  flowing while the log syncs. Acknowledgements still wait for a majority's fsync (next
  section).

Either arm meets the row if all five row claims hold for it, on this harness.

## Why async is inside the row's configuration (the row's durability is unchanged)

The row's durability has two parts: fsync on, and an order acknowledged only once a majority
of replicas has fsynced it. The async path keeps both.

1. **The leader counts its own copy only once its disk holds it.** `Node::advance_commit`
   (`src/raft/raft.cpp`, the loop below "Highest N > commit_index") counts the leader as one
   vote for index n only if `durable_index() >= n`. With `durable_acks` on,
   `Node::durable_index()` (`src/raft/raft.h`) returns `durable_index_`, not
   `last_log_index()`.
2. **A follower acknowledges only what its disk holds.** In `AppendEntries` handling
   (`src/raft/raft.cpp`), with `durable_acks` on, `r.match_index = std::min(matched_,
durable_index_)`. The leader's `match_index_` (the other votes in `advance_commit`) comes
   only from these answers. `set_durable()` sends a later acknowledgement when the disk
   catches up.
3. **Durable means an fdatasync returned.** The host sets `cfg_.raft.durable_acks =
store_->trailing_durability()` (`src/server/replica.h`, before the node is made). It feeds
   the node only `node_->set_durable(store_->durable_index())` at the start of a pass
   (`replica.h`, the `durable_moved_` line). The v2 store's `durable_index()` is
   `syncer_->done()` (`src/raft/file_log_store.h`). `LogSyncer::done()` is
   `SyncLedger::done()`, which moves only in `SyncLedger::finish` after the sync of that
   generation of the file returned success (`src/raft/sync_ledger.h`). A failed sync aborts
   the replica.
4. **An order is acknowledged only after it commits and is applied.** The Submit completion
   `done(Result::Applied, ...)` runs in the loop for entries that `take_committed()` returned
   (`replica.h`), that is, only up to `commit_index_`. `commit_index_` moves on a leader
   only in `advance_commit`.

With 3 replicas, an acknowledged order is therefore on at least 2 disks, the leader's counted
like any other. This is the same rule as with fsync on the loop. Only the thread that waits
for the disk changes.

**Tests that hold the rule.**

- `tools/tests/test_replication.py::test_with_fsync_off_the_loop_an_order_still_waits_for_two_disks`.
  It runs a 3-replica cluster with `--raft-fsync-async` and the server's default files
  (v2). Each replica's fsync of appended entries can be slowed by a test file
  (`EXCHANGE_TEST_FSYNC_DELAY_FILE`, applied in the v2 store's `sync_fd`). For each choice of
  two slow disks (both followers; the leader and one follower, each way), an order must take
  at least 0.75 x 400 ms. A follower that acknowledged what it had only written, or a leader
  that counted itself before its own fsync returned, answers at once and fails. CI's gRPC
  job runs it on every PR.
- `test_a_leader_with_a_slow_disk_keeps_its_seat_with_fsync_off_the_loop`, with its control
  `..._loses_its_seat_with_fsync_on_the_loop`, shows the point of the change: a slow leader
  disk no longer silences heartbeats.
- `tests/raft_test.cpp` `RaftDurable.*` holds the node rule in the simulator:
  `CommitNeedsAQuorumOfDisksNotTheLeaders`, `TheLeadersDiskAndOneFollowersCommit`,
  `AWholeClusterPowerLossKeepsWhatWasApplied` and the scripted follower cases.

So no new test is needed; the existing one already covers async mode on the current default
files.

**The earlier "separate experiment" text.** The frozen 12-21 prediction's Limits and the
README's Limits call fsync off the loop a separate experiment, with its own row. That was
written before the question was ruled on. Control's ruling (2026-12-24): moving the fsync off
the event loop while keeping the ack after a majority's fsync (the etcd and TiKV pattern) is a
code change inside the row's configuration. The frozen 12-21 file is not edited. If the async
arm meets the row here, the outcome PR updates the README Limits sentence and quotes this
section's reason. Had the ack come before a majority fsync, the arm would have been its own
row.

## What has been seen (exploration and earlier scored runs; none of it is scored here)

**The 14 kills over 100 ms at 3d87352** (`bench/results/soaks-kills1000-50984031518-{0,1,2}.json`,
`kill_detail`):

- **2 kills on the Intel Xeon 8370C** (kills 252 and 980, 104.5 and 105.2 ms). No dropped
  tick, one pre-vote round, no refusal. The drawn timeouts were 16/17 and 17 ticks, the top of
  10 to 17. The election took 94.7 and 84.1 ms; the client's next success came 9.4 and
  20.7 ms after the new leader's commit.
- **12 kills on the two AMD EPYC 9V45 runs.** Every one had a surviving replica with dropped
  ticks (1 to 108). These runs carry no per-pass split.

**The mechanism, from the 12-23 Raft-files A/B** (`bench/results/raft-files-ab-gha-3e55b61`).
That run used three NVMe runners (two EPYC 9V74, one Xeon 8573C), 600 kills per arm, fsync
on, and recorded each survivor's slow passes with their part split and thread CPU:

- Every stalled pass in a kill over 100 ms was a disk wait. The append or meta part was the
  whole pass; `cpu_us` was about 0.1 ms in passes of 50 to 580 ms, with 1 to 5 voluntary and
  0 involuntary context switches.
- The two survivors usually stalled together, with the same start and length: three replicas
  share one filesystem.
- Lane 1's bpftrace on a 9V45 NVMe runner (offload 51229880140) put the fsync off-CPU time at
  58% `jbd2_log_wait_commit` and 42% `folio_wait_writeback`. Two 7763 runners with a virtual
  SCSI disk had no fsync over 16 ms and no kill over 100 ms in 600.

**v2 files.** In that A/B, kills over 100 ms fell from 32 to 13 of 600. All 13 were on the
9V74s; the Xeon had 0 of 200. Of the 13:

- 8 had a survivor blocked in fdatasync until 90 ms or more after the kill;
- 4 had a stall that ended before the kill but stretched a survivor's election timeout (22 to
  51 ticks) or alive window, so pre-votes were refused;
- 1 had a candidate's 63 ms meta write;
- 1 (117.2 ms) had no slow pass and is not explained.

With one of three replicas killed, both survivors are needed for the vote and for the commit.
With durable acks the commit still needs both survivors' disks. My expectation is therefore
that async removes the stretch and meta kills, and not the 8 where a disk was blocked past
90 ms. Control expects async may remove those too. This run decides.

**Fsync off the loop and elections with no fault.** In the 12-08 `chaos-ab` soak, fsync on the
loop had 758 elections no fault caused (on 5 of 10 runners) and fsync off it had 0, on the
same runners (`bench/results/soaks-chaos-ab-48079182533.json`).

## The run

- **Workflow:** `soaks.yml`, job `kills_ab`, dispatched once with `workflow_dispatch` on main
  at the merge commit of this PR, created after the merge. Inputs: `suites=kills_ab`,
  `kills_runs=3`. `kills_fsync` and `raft_files` are not read by this job: the arms and the
  files are fixed in `scripts/kills_ab_block.sh`.
- **One dispatch, counted whatever runners it draws.** No job is cancelled, rerun or replaced
  to avoid a CPU model or a disk. The one exception is a job that fails before its first kill
  (apt, build, or a runner that never came). It has drawn nothing scorable, so it may be
  re-run once with "re-run failed jobs". The outcome logs every such re-run with its reason. A
  job that started killing is counted as it is.
- **Per runner (matrix run 0, 1, 2), one job:** checkout, the same apt packages, Release build
  and `uv sync` as the `kills` job. Then 4 blocks of 500 kills, each a fresh 3-replica group in
  its own directory under `/mnt/kills-ab`. Arms by matrix run: runs 0 and 2 go sync, async,
  async, sync (ABBA); run 1 goes async, sync, sync, async (BAAB). Each runner contributes one
  sync-first pair and one async-first pair, and 1,000 kills per arm. The whole run is
  3 x 1,000 kills per arm.
- **The row's harness in each block:** `uv run chaos --kills 500` with plain leader kills
  (SIGKILL; restart 0.5 s later; next kill 1 s after the rejoin). 3 replicas, 2 symbols, 5 ms
  tick, Raft over TCP, the gRPC client with one call in flight, and the chaos tool's flow and
  checks.
- **Declared differences from the row's earlier runs.** These are the same in both arms:
  1. **Two 500-kill groups per arm per runner instead of one 1,000-kill group.** So each arm
     has six group starts, not three. The worst kills at 3d87352 came early in a run (kills
     12 and 15), so this gives the slow tail more chances, not fewer.
  2. **v2 Raft files.** This is the server's default, but the chaos tool defaults to v1, so
     the script passes `--raft-files v2`.
  3. **`--slow-pass-ms 20`.** Each replica logs a Raft loop pass of 20 ms or more, at the
     cost of one `getrusage` per pass.
  4. **The disk probe.** `scripts/kills_disk_probe.py` runs for the whole job beside the
     replicas, in `/mnt/kills-ab`. Every 10 ms it overwrites one 4 KiB block of a
     preallocated, written file and fdatasyncs it, which is what a v2 append does, at about
     1% of the replicas' sync count. It records each sync and each late wake-up of 10 ms or
     more.
- **Raw results after every round:** the chaos tool rewrites its `--out` file every 50 kills
  as a partial run. Each block's file is uploaded as its own artifact (`if: always()`) right
  after the block, and the probe's JSON lines are flushed as written.
- **Job time.** Each block is about 16 to 18 minutes (run 50984031518: 33 to 35 minutes per
  1,000 kills), so a job takes about 75 minutes with setup. Pessimistic: 45 minutes per 1,000
  kills plus 15 of setup, 105 minutes. The job timeout is 240 minutes, at least 2x that. The
  three jobs run one at a time (`max-parallel: 1`, as `kills`), about 4 hours in all. Disk:
  about 1.8 GB of replica files per runner, kept to the end of the job (no deletion between
  blocks, so no discard runs inside a block).
- **Tiny dry run before the scored dispatch:** the same scripts at 20 kills per block, one
  runner (offload run 51634652556, commit 54bf744, an AMD EPYC 9V45 with a "MSFT NVMe
  Accelerator v1.0" disk, ext4 with `data=writeback,commit=30,nobarrier`). Every block
  file passed the completeness check, with 0 extra elections and none lost. The slowest kill
  was 96.0 ms. The probe logged 93 syncs of 20 ms or more in about 170 s, the longest at
  107 ms. This run is not scored and not part of the result. It led to two changes before
  this file was pushed: the classification window became the failover itself (rule 3 above
  covers a stall just before the kill), and M3 was added. The disk model now comes from
  `/sys/dev/block` of the probe file's device, because the mount names `/dev/root`.

## Scoring

The artifacts go unchanged to `bench/results/failover-ab-<run>/`: 12 block files
`kills-ab-R-B-ARM.json` and 3 probe files `kills-ab-probe-R.jsonl`. Then:

    python3 scripts/failover_ab_score.py build bench/results/failover-ab-score-<run>.json --run <run> --commit <sha> bench/results/failover-ab-<run>
    python3 scripts/failover_ab_score.py check bench/results/failover-ab-score-<run>.json

`check` recomputes the score from the committed files. Each CPU model and disk model goes in
the outcome, from the probe's start line.

**Complete block (R1):** the file is present, not partial, at the merge commit, the right arm
(`fsync` true for sync, `"async"` for async; the stamp's run, block and arm match the order),
`raft_files` v2, Raft over TCP, the gRPC client, plain kills, 3 replicas, 5 ms tick,
`slow_pass_ms` 20. It has 500 kills, 500 failovers and 500 `kill_detail` entries, each with a
failover time, terms and a kill time.

**A slow kill** is a failover of 100 ms or more. Each kill is classified by evidence in its
window, which is the failover itself, from the kill to the first success:

- **disk**, any of three:
  1. a surviving replica logged a pass of 20 ms or more, overlapping the window, whose disk
     parts (meta, snapshot, rewrite, append, extend) are at least half the pass, with
     thread CPU under half of them;
  2. a probe sync of 20 ms or more overlaps the window;
  3. a survivor's election timeout at the kill was stretched (over 17 ticks), and that
     survivor logged such a disk pass in the 500 ms before the kill. The adaptive timeout
     stretches after a wide pass, which is how a stall that ended before the kill still
     delays it.
- **cpu:** no disk evidence, and a survivor pass of 20 ms or more at least half on CPU, or a
  probe wake-up 20 ms or more late, overlapping the window.
- **top:** neither. Every survivor that started a pre-vote round started exactly one, at a
  timeout of 15 to 17 ticks. There was no refusal, no timeout over 17 ticks at the kill, and
  no survivor more than 3 ticks behind (15 ms in all, under the 20 ms threshold: no stall the
  instruments could see).
- **unexplained:** the rest.

The 20 ms threshold is four ticks and twice the probe's period: no finer than the
instruments. The probe must have run over every block: started before its first kill, still
writing after its last, never silent for 10 s in between.

**The evidence must be specific to slow kills (M3).** On a busy disk a probe stall can land
in any kill's window by chance. So the same classifier runs on every kill under 100 ms too,
and the share of slow kills classed disk must be at least 3 times the share of the other
kills classed disk. In the dry run (below), 1 in 40 kills per arm under 100 ms had disk
evidence on a 9V45 NVMe runner with 93 probe syncs over 20 ms in under 3 minutes.

**False elections, and why they are judged this way.**

- **Baseline:** 3d87352, three runs of 1,000 kills. Extra elections between kills 0 / 12 / 26
  (pooled 38); inside a failover 0 / 4 / 1 (pooled 5); terms per kill 1.000 / 1.016 / 1.027
  (pooled 1.0143).
- **Why not per CPU model:** the CPU model is not what moves this count. The two 9V45 runs of
  the baseline, one model, had 12 and 26. The tail tracks the disk; on 7763/sda runners there
  were no stalls. This dispatch may also draw none of the baseline's models (8370C, 9V45),
  which would leave nothing to compare.
- **So "no worse" is judged two ways:**
  1. **Against the baseline**, pooled over each arm's 3,000 kills (the baseline's size), with
     a tolerance: at most 1.5 x the baseline's pooled count + 5. That gives at most 62
     between kills, at most 12 inside failovers, and at most 1.0247 terms per kill. Terms per
     kill is 1 + (between + within) / kills, so it follows from the other two; it is scored
     anyway. The tolerance is there because a fresh draw of three runners on unchanged code
     varies at least 2x (12 against 26 on one model). Without it, the claim would test the
     draw, not the code.
  2. **Paired, the sharp test of "electing more eagerly"** (claim E4): on the same runners,
     async may not have more extra elections (between + within) than sync pooled. In each
     order (sync-first pairs, async-first pairs, pooled over runners) async may exceed sync by
     at most 2. The slack keeps a 1-against-0 difference from deciding a claim.

## Claims

The row is met for an arm only if all five of its row claims hold. Each claim is scored for
each arm on that arm's 6 blocks (3,000 kills).

| #   | Claim                                                                                              | P sync | P async |
| --- | -------------------------------------------------------------------------------------------------- | ------ | ------- |
| R1  | 3 runners x 2 complete blocks of 500 kills (above), at the merge commit                            | 0.85   | 0.85    |
| R2  | Every one of the arm's 3,000 failovers under 100 ms (strictly)                                     | 0.02   | 0.03    |
| R3  | No acknowledged order lost, none accepted twice, in any of its blocks                              | 0.95   | 0.95    |
| R4  | No acknowledged order reordered (`reordered_acknowledged` 0, not None) in any block                | 0.95   | 0.95    |
| R5  | Every block's input and event logs identical across replicas, no history gap, and the logs replay  | 0.9    | 0.9     |
| E1  | Extra elections between kills, pooled: at most 62 (baseline 38)                                    | 0.75   | 0.95    |
| E2  | Extra elections inside a failover, pooled: at most 12 (baseline 5)                                 | 0.85   | 0.9     |
| E3  | Terms per kill, pooled: at most 1.0247 (baseline 1.0143)                                           | 0.75   | 0.9     |
| B   | Kills of 100 ms or more, pooled over 3,000: sync 3 to 45, async 2 to 35                            | 0.65   | 0.65    |
| M1  | Every kill of 100 ms or more is disk or top, except at most max(2, 10% of them) cpu or unexplained | 0.7    | 0.6     |
| M3  | Share of slow kills classed disk at least 3x the share of kills under 100 ms (with 4 or more slow kills; else void) | 0.8 | 0.7 |

Paired claims:

| #   | Claim                                                                                                                                                                                        | P    |
| --- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---- |
| E4  | Async's extra elections (between + within) at most sync's pooled, and at most sync's + 2 in each order                                                                                       | 0.85 |
| P1  | Async has fewer kills of 100 ms or more than sync pooled, and no more in either order                                                                                                        | 0.5  |
| B3  | Async's count / sync's count in 0.3 to 1.0 (scored only if sync has at least 5; else void)                                                                                                   | 0.6  |
| M2  | **The floor stays:** of async's kills of 100 ms or more that are not top, at least half have a probe sync of 20 ms or more in the window (scored only with at least 4 such kills; else void) | 0.55 |

**P(row met): about 0.02 for sync and 0.03 for async, so about 0.02 to 0.05 that either
does.**

- **Top-of-range kills cap both arms.** They come at about 1 per 1,000 kills on any runner:
  2 of 2,589 clean single-round kills at 3d87352, plus 2 kills of 101 and 105 ms among the
  A/B's 600 v1 kills on a 9V74 with no slow pass, at most 2 dropped ticks and a timeout of 16
  or 17 ticks. Neither arm changes the timeout range, so 3,000
  kills expect about 3, and P(none) is about 0.05 even on a perfect disk.
- **The disk tail.** On top of that, any NVMe runner adds the disk tail. My expected counts,
  per runner per 1,000 kills:

  | Runner                   | sync    | async                                              |
  | ------------------------ | ------- | -------------------------------------------------- |
  | 9V74                     | 0 to 65 | about two thirds of sync (the 8 floor kills of 13) |
  | 9V45                     | 2 to 8  | about two thirds of sync                           |
  | Xeon (8370C, 8573C)      | 0 to 8  | 0 to 6                                             |
  | 7763 with a virtual disk | 0 to 3  | 0 to 3                                             |

  Three runners avoid every NVMe disk perhaps one time in eight.

## Considered and not taken: a lower election-timeout maximum (17 to 15 ticks)

This would aim at the top-of-range kills. In the 2,589 clean single-round kills of 3d87352
(no dropped tick, one pre-vote round, no refusal), by the smallest timeout that fired:

| fired at | kills | election median / max (ms) | failover median / max (ms) | 95 ms or more | 100 ms or more |
| -------- | ----- | -------------------------- | -------------------------- | ------------- | -------------- |
| 14 ticks | 311   | 70.6 / 86.0                | 75.5 / 94.1                | 0             | 0              |
| 15 ticks | 214   | 75.6 / 88.1                | 80.1 / 97.7                | 2             | 0              |
| 16 ticks | 138   | 80.5 / 94.7                | 86.2 / 104.5               | 3             | 1              |
| 17 ticks | 42    | 84.9 / 87.7                | 90.6 / 105.2               | 7             | 1              |

The coordinator's decision (2026-12-24): not taken. It buys 2 of the 14 kills. It also shortens how
long followers wait out a leader stalled in fsync, which risks the false-election claims on
NVMe runners. The minimum, which sets the alive window, would not change, and safety would
not either, but the risk is not worth 2 kills. So both arms keep 10 to 17 ticks, and the
top-of-range tail stays in both.

## Expected figures (not scored)

- **Failover median:** 62 to 70 ms in both arms. Async is perhaps 1 to 3 ms lower: a
  candidate's meta write is still on the loop, but no append fsync is ahead of it.
- **Extra elections between kills:** sync 0 to 60 pooled, mostly on NVMe runners. Async 0 to 5.
- **Slow kills by class:** sync mostly disk, plus 1 to 5 top. Async: disk with a probe stall
  past 90 ms after the kill, plus the same top count.
- **Acknowledged orders:** 0.35 to 0.9 million per block.
- **Job time:** 70 to 90 minutes per job.

## If it misses

The outcome gives every claim, and each slow kill's class and evidence by arm, runner, order,
CPU model and disk model. The README keeps the 3d87352 miss and adds this run's sync result
beside it with its date and the mechanism in one sentence. If async meets the row, the README
says so with the old miss beside it. If it does not, async gets its own dated line in the same
row, with its count. No rerun is scored against this prediction.

## Limits (stated before the run)

- **One harness: 3 replicas on one runner's disk.** In a deployment each replica has its own
  disk, and a survivor's stall would not be the other survivor's. This run says nothing about
  that case. Replicas on separate runners would be another configuration and another row.
- **The probe is one file on the same filesystem.** It sees device-wide and journal-wide
  stalls, not a stall of one replica's own file (its pages under writeback). A kill delayed by
  that alone is disk-classified only through a slow pass, and with async the append's fsync is
  off the loop, so it shows in no pass. M1 and M2 can miss for that reason. The outcome would
  say so, not count it as disk.
- **The top-of-range tail is untouched** (above), so neither arm is likely to meet the row.
- **Power loss.** No injected fault can lose an unsynced write. Durability under power loss
  rests on the tests and the simulator's whole-cluster power loss, as before.

## Addendum, 2026-12-24 (before the pin and before any scored dispatch)

The text above was pushed at `facd91a` and stays as written. This addendum records the
verifier's first pass on the scorer and the coordinator's rulings on it. **No band, bound,
probability or claim threshold changes.** Where the scorer and the text above disagreed, the
rulings below decide, and the scorer now follows them. The scored dispatch is still one
`soaks.yml` run with `suites=kills_ab`, `kills_runs=3`, on main at the merge commit.

**1. A kill with a missing survivor trace is "unclassified".** The chaos tool records a
survivor's trace as None when that replica's `Info` does not answer within 0.2 s
(`exchange_sdk.chaos.election_trace`). The scorer at `facd91a` crashed on such a kill. Now:
- A kill is unclassified if both surviving replicas' traces are not present. That covers one
  trace None, both None, fewer than two survivors, or no `kill_detail` entry.
- An unclassified kill is never disk evidence (by pass or by probe) and never top-of-range,
  whatever its passes or the probe show.
- It counts against M1's allowance, with cpu and unexplained.
- A slow one still counts as slow for R2, B, B3 and P1. A fast one never counts as fast disk
  evidence in M3.

At 3d87352, 0 of 6,000 survivor traces were None, as were 0 of 160 in the first dry run.

**2. M1's allowance is the text's "at most max(2, 10% of them)", read strictly:**
max(2, floor(n / 10)). For n kills of 100 ms or more, the allowance is 2 at n = 20, 21 and 29,
and 3 at n = 30 and 31. The scorer at `facd91a` rounded up (3 at n = 21 to 29). That was looser
than the text, so it is corrected.

**3. Correction to the dry-run paragraph.** The longest probe sync in offload run 51634652556
was **141.8 ms**, not 107 ms. Three were 100 ms or more: 107.4, 109.5 and 141.8 ms. The 107 ms
figure was the first slow sync in the file, not the longest.

**4. M3 when neither group has disk evidence.** The claim stands as scored. With no disk
evidence on slow or on fast kills it holds, but only vacuously. The score's M3 entry now
carries `vacuous: true` in that case, and the outcome will say "held vacuously". M3 is also
compared in integers, slow_disk x fast_kills >= 3 x fast_disk x slow_kills. That is the
same claim, without rounding at the edge.

**5. The timeout table ("Considered and not taken") is corrected.**

- **Grouping rule:**
  - A clean single-round kill has both survivor traces present. Neither survivor dropped a
    tick or refused a pre-vote, neither started more than one pre-vote round, and at least
    one started one.
  - Its row is the smallest `fired_timeout_ticks` among the survivors that started a round.
    A survivor that started none still carries the timeout of its last fire from before the
    kill, so it is left out.
- **Source:** the 2,589 clean kills are as stated. The per-row figures in the table above did
  not reproduce under this rule. `scripts/failover_timeout_table.py` reproduces the table
  below, and a test pins it.
- **The table:**

| fired at | kills | election median / max (ms) | failover median / max (ms) | 95 ms or more | 100 ms or more |
| -------- | ----- | -------------------------- | -------------------------- | ------------- | -------------- |
| 14 ticks | 337   | 70.6 / 86.0                | 75.4 / 94.1                | 0             | 0              |
| 15 ticks | 234   | 75.5 / 88.1                | 79.9 / 97.7                | 2             | 0              |
| 16 ticks | 153   | 80.4 / 94.7                | 86.2 / 104.5               | 2             | 1              |
| 17 ticks | 45    | 84.9 / 87.7                | 90.6 / 105.2               | 8             | 1              |

The conclusion is unchanged: a 15-tick maximum removes the 2 top-of-range kills over 100 ms
and no others. It was not taken.

**6. Two more completeness checks (R1), which only make scoring stricter.**
- **Stamps:** each block's stamp now carries the runner's host name and the workflow run id
  (`scripts/kills_ab_block.sh`). The probe's start line carries its matrix run, host name and
  run id (`kills_disk_probe.py --run`).
- **Probe membership:** a block fails R1 if:
  - its stamp lacks the host name or the run id;
  - its runner's probe file has no start line;
  - the probe's start line names another matrix run, host, run id or CPU model than the block.

  A missing probe file is not a completeness failure; the coverage claims (M1, M2, M3) fail
  instead, as before.
- **CPU model:** the runner's four blocks must name one CPU model, and not None. Otherwise
  every block of that runner fails R1.

**7. A second dry run, through the workflow job itself.** `soaks.yml` gained a suite
`kills_ab_dry`: the same `kills_ab` job at 20 kills per block, never scorable, because R1
needs 500. It ran once, unscored: run 51644473435 at `a2bfba6`, one runner, an AMD EPYC 9V74
with an "MSFT NVMe Accelerator v1.0" disk.
- **The job:** all four block files and the probe file were uploaded. Every block passed the
  scorer's completeness checks, run at 20 kills. The probe's start line names the disk model,
  matrix run, host and run id, and they match the blocks.
- **What it saw, for the record only:**
  - The disk was bad: 198 probe syncs of 20 ms or more, the longest 798 ms.
  - Kills of 100 ms or more: 1 and 1 in the two sync blocks, 0 and 6 in the two async
    blocks. The slowest was an async kill of 893.8 ms with two terms (one extra election).
  - All 8 slow kills classify as disk.
  - In the async block, the long passes were term or vote saves (the meta part), which stay
    on the Raft loop in async mode, during the election.
- **Not scored:** 80 kills on one runner score nothing. It was seen after the bands were
  frozen and changes none of them, as the coordinator ruled.

**8. Not changed, stated for clarity.** Extra elections are counted between kills and inside
failovers, as in the baseline (`exchange_sdk.chaos.extra_elections`). A term that starts
before a block's first kill is in neither count, in either arm or in the baseline. That
keeps the comparison like with like.

**9. Tests.** `tools/tests/test_failover_ab_score.py` now pins:
- every claim's boundary: each R1 key, stamp and count; exactly 100.0 ms is slow; the
  completeness gate on R2, E1 to E3, B, M1 and M3; each R5 part;
- E2 at 12 and 13, E3 at 1.0247 and 1.025, E4's slack of exactly 2;
- all eight band edges and the ratio edges;
- the M1 allowance at n = 20, 21, 29, 30 and 31, and M1's counting of cpu, unexplained and
  unclassified kills;
- the M2 and M3 parameters;
- each classifier threshold and rule part;
- the probe edges: exactly 20 ms, no start line, a probe that stopped early;
- the new checks above.

The verifier's 145 text mutants were adapted to the changed lines, and 18 were added for the
new code. All 163 are killed.

## Addendum 2, 2026-12-24 (before the pin)

R1 also needs every block's stamped workflow run id to equal the run being scored
(`failover_ab_score.py build ... --run RUN`), so all three runners' blocks come from one
dispatch. This only makes scoring stricter.

## Outcome (2026-12-24, run 51657856929 at `85233c1`)

**The sync arm met the row in this run: 3,000 of 3,000 failovers under 100 ms. The async arm did not: 2,999 of 3,000. The row stays not met.** Both band claims missed low, P1 missed, B3, M2 and M3 were void, and E1 to E4 and M1 held. This run drew no runner with the disk the prediction's tail rests on, so the A/B is no test of moving fsync off the loop (the reading below separates fact from inference).

**Run.** `soaks.yml` dispatched once on main at the merge commit of this prediction's PR (#184), `85233c169fadc14647b2754035ab37e10cb543f9`, created 2026-12-24T20:02:22Z, `suites=kills_ab`, `kills_runs=3`. The run's head SHA was that commit. All three `kills_ab` jobs succeeded, one after another:

| job | started | completed | minutes |
|---|---|---|---|
| kills_ab (0) | 2026-12-24T20:02:58Z | 2026-12-24T21:10:25Z | 67.5 |
| kills_ab (1) | 2026-12-24T21:10:42Z | 2026-12-24T22:17:50Z | 67.1 |
| kills_ab (2) | 2026-12-24T22:17:56Z | 2026-12-24T23:26:58Z | 69.0 |

Job times are GitHub's (`bench/results/failover-ab-jobs-51657856929.json`), just under the expected 70 to 90 minutes. All 12 block files and 3 probe files are in `bench/results/failover-ab-51657856929/` as downloaded. Every block has rc 0, its commit, its run id 51657856929, a probe start line that matches it, and no problem from the scorer. Nothing was cancelled or rerun.

**Score.** `bench/results/failover-ab-score-51657856929.json`, from the scorer as merged:

    python3 scripts/failover_ab_score.py build bench/results/failover-ab-score-51657856929.json --run 51657856929 --commit 85233c169fadc14647b2754035ab37e10cb543f9 bench/results/failover-ab-51657856929

`check` on the committed file passes.

**Runners.**

| runner | order | CPU | cloud | disk | probe syncs | of 20 ms or more | late wake-ups of 20 ms or more |
|---|---|---|---|---|---|---|---|
| 0 | sync async async sync | Intel Xeon 6975P-C | AWS | device-mapper root over Amazon EBS and EC2 instance-store NVMe (job-log lsblk) | 392,519 | 2 | 0 |
| 1 | async sync sync async | Intel Xeon 6975P-C | AWS | device-mapper root over Amazon EBS and EC2 instance-store NVMe (job-log lsblk) | 390,653 | 0 | 0 |
| 2 | sync async async sync | AMD EPYC 7763 | Azure | Virtual Disk (probe and lsblk) | 400,055 | 7 | 0 |

The probe's `disk_model` is null on runners 0 and 1: their root is `/dev/mapper/cow-root`, and the probe reads the model of the filesystem's own device, which device-mapper hides. The disk facts for those two come from the job log's `lsblk`: `cow-root` sits on `nvme0n1p1` (model "Amazon Elastic Block Store", 150G) and on `nvme1n1` ("Amazon EC2 NVMe Instance Storage", 220.7G). Runner 2's root is `/dev/sda1`, "Virtual Disk". No runner had the "MSFT NVMe Accelerator v1.0" disk on which the 12-23 Raft files A/B saw its stalls. The 12-22 run (`3d87352`) drew three Azure runners (an Intel Xeon Platinum 8370C and two AMD EPYC 9V45) whose disk model is not in its result files.

**Per block.**

| block | arm | pair order | kills | median | p99 | max | 100 ms or more | acknowledged |
|---|---|---|---|---|---|---|---|---|
| 0-0 | sync | sync_first | 500 | 63.8 ms | 91.5 ms | 96.8 ms | 0 | 1,120,584 |
| 0-1 | async | sync_first | 500 | 65.2 ms | 91.1 ms | 92.0 ms | 0 | 1,246,397 |
| 0-2 | async | async_first | 500 | 64.3 ms | 90.6 ms | 93.3 ms | 0 | 1,261,934 |
| 0-3 | sync | async_first | 500 | 63.8 ms | 90.3 ms | 91.7 ms | 0 | 1,124,223 |
| 1-0 | async | async_first | 500 | 63.9 ms | 90.3 ms | 94.3 ms | 0 | 1,247,544 |
| 1-1 | sync | async_first | 500 | 62.8 ms | 89.9 ms | 92.7 ms | 0 | 1,127,842 |
| 1-2 | sync | sync_first | 500 | 63.8 ms | 91.7 ms | 94.7 ms | 0 | 1,119,963 |
| 1-3 | async | sync_first | 500 | 64.2 ms | 90.5 ms | 92.0 ms | 0 | 1,215,397 |
| 2-0 | sync | sync_first | 500 | 62.9 ms | 88.9 ms | 92.3 ms | 0 | 727,871 |
| 2-1 | async | sync_first | 500 | 65.2 ms | 92.8 ms | 94.7 ms | 0 | 790,371 |
| 2-2 | async | async_first | 500 | 63.9 ms | 91.8 ms | 133.7 ms | 1 | 787,426 |
| 2-3 | sync | async_first | 500 | 64.7 ms | 90.5 ms | 95.5 ms | 0 | 732,445 |

Per arm: sync median 63.6 ms, p99 90.6 ms, max 96.8 ms, 5,952,928 acknowledged; async median 64.6 ms, p99 90.8 ms, max 133.7 ms, 6,549,069 acknowledged.

**Claims, as scored.**

| claim | sync | async |
|---|---|---|
| R1. Three runners, 1,000 complete kills per arm | yes | yes |
| R2. Every failover under 100 ms | yes: 3,000 of 3,000 | **no**: 2,999 of 3,000 |
| R3. None lost or accepted twice | yes | yes |
| R4. None reordered | yes | yes |
| R5. Logs identical and replayed | yes | yes |
| E1. Extra elections between kills, at most 62 | yes: 0 | yes: 0 |
| E2. Extra elections inside a failover, at most 12 | yes: 0 | yes: 0 |
| E3. Terms per kill, at most 1.0247 | yes: 1.0 | yes: 1.0 |
| B. Kills of 100 ms or more in band (sync 3 to 45, async 2 to 35) | **no**: 0, below | **no**: 1, below |
| M1. Cpu, unexplained and unclassified at most max(2, 10%) | yes: 0 of 2 allowed | yes: 0 of 2 allowed |
| M3. Disk share of slow kills at least 3x that of fast kills | void (0 slow kills, under 4), vacuous false | void (1 slow kill, under 4), vacuous false |

| paired claim | figure | held |
|---|---|---|
| E4. Async's extra elections at most sync's, and at most sync's + 2 in each order | sync-first 0 against 0, async-first 0 against 0 | yes |
| P1. Async has fewer kills of 100 ms or more than sync, and no more in either order | async 1 against sync 0 pooled; sync-first 0 against 0, async-first 1 against 0 | **no** |
| B3. Async / sync in 0.3 to 1.0 | void: sync under 5 | void |
| M2. Half of async's not-top slow kills have a probe stall | void: 1 such kill, under 4 | void |

row_met: sync true, async false. No void claim is vacuous: void means too few slow kills to score, and `vacuous` is false in both arms' M3.

**The one slow kill.** Async, runner 2 (the AMD EPYC 7763), block 2, kill 14: 133.7 ms, election 87.3 ms, classed disk both by a survivor's disk pass and by a probe sync of 20 ms or more in the window, which ran past 90 ms after the kill. Both survivors ran one pre-vote round and fired at 12 and 13 ticks, one with 3 dropped ticks. Sync had no kill of 100 ms or more; its slowest was 96.8 ms. Of the kills under 100 ms, none in either arm had disk evidence (0 of 3,000 sync, 0 of 2,999 async).

**Against the expected figures (not scored).** Medians 63.6 ms sync and 64.6 ms async, inside 62 to 70; async came out 1.0 ms higher, not the 1 to 3 ms lower expected. Extra elections between kills 0 in both arms (sync expected 0 to 60). Slow kills by class: the expected 1 to 5 top-of-range kills per arm did not come, none in either arm, against about 3 per arm expected (P(none) about 0.05 per arm in the claims' text). Acknowledged orders 727,871 to 1,261,934 per block: above the expected 0.35 to 0.9 million on the 8 blocks of the two AWS runners, inside it on runner 2's 4. Jobs 67.1 to 69.0 minutes, just under the expected 70 to 90.

**The store, as declared.** The prediction declared the difference from the 12-22 run before the pin: "v2 Raft files. This is the server's default, but the chaos tool defaults to v1, so the script passes `--raft-files v2`." The 12-22 run (`3d87352`) used the store of its time, today's v1 files. So today's sync arm and the 12-22 run differ by the store. This run is not a rerun of 12-22 and is not presented as one, and its count is not pooled with 12-22's.

**The same configuration on 12-23.** The 12-23 Raft files A/B (`2026-12-23-raft-files-ab.md`, Outcome) ran the same server, store and fsync flags as today's sync arm: `--raft-files v2`, `--raft-fsync`, 3 replicas, Raft over TCP, a 5 ms tick, the gRPC client with one call in flight, plain SIGKILL, slow passes at 20 ms. Between its commit `3e55b61` and `85233c1` the server and store differ only in the default flip (#173), and both runs pass the flag. Its v2 arm had 13 of 600 kills of 100 ms or more, all 13 on one of its three runners (dispatch 3, 51518343797, an AMD EPYC 9V74 with the MSFT NVMe Accelerator disk); the other two, an EPYC 9V74 and a Xeon Platinum 8573C on the same disk model, had 0 of 200 each (counted from the committed raw files). What differs: kill timing (12-23 seeded each gap and restart delay, 0.5x to 1.5x; today fixed gaps of 1 s and restarts at 0.5 s), group length (50 kills per group after a steady and a rewrite phase, against 500 kills per group), the probe running beside the replicas today, and the cloud and disk. It is a different experiment, but it shows the current default store with kills over 100 ms on that disk. That is why the row stays not met.

**Reading the result.** Facts first:

- This draw had no runner with the MSFT NVMe Accelerator disk, and few probe stalls: 2, 0 and 7 syncs of 20 ms or more in about 65 minutes per runner. The workflow dry run on an EPYC 9V74 with that disk (51644473435) saw 198 in 179 s of probing, and the offload dry run on an EPYC 9V45 with it (51634652556) saw 93 in about 170 s.
- Kills of 100 ms or more: 0 sync and 1 async, against bands of 3 to 45 and 2 to 35. The prediction expected 3 to 45 slow sync kills. It allowed for a draw like this one only as: "Three runners avoid every NVMe disk perhaps one time in eight." Its runner table had no row for AWS Xeon 6975P-C runners; by the probe, these two behaved like its quiet rows. (The table's disk tail is the Azure runners' MSFT NVMe Accelerator; the AWS runners here have NVMe-attached EBS and instance storage, a kind of disk the table did not list.)
- About 3 top-of-range kills per arm were expected; none was seen in either arm.

Inference, labelled as one: the slow-disk tail was not drawn, so this A/B says nothing for or against moving fsync off the loop. It is an inference because the run cannot show what a runner with that disk would have read today.

**A new observation, not a claim.** This is the first failover run with v2 Raft files and the disk probe on AWS Xeon 6975P-C runners (the 12-21 run at `bfb5d50`, v1 files and before the Raft TCP fix, drew one such runner, with no probe). On their device-mapper roots over EBS and instance-store NVMe the probe saw 2 and 0 syncs of 20 ms or more in about 65 minutes each, and their 4,000 kills (2,000 per arm) had none of 100 ms or more. The next prediction's gate will depend on which runners stall, so this is recorded.

**Record.** The README keeps the `3d87352` line, now labelled v1 Raft files, and adds this run's sync result (v2 Raft files) and the async result as their own dated lines. The README Limits sentence on fsync off the loop stays as it is: this prediction updates it only "if the async arm meets the row here", and it did not. No rerun is scored against this prediction. Follow-up for the next prediction's harness: the probe should resolve the devices behind a device-mapper root, so the disk model is in the result file rather than only in the job log.

## Observations after scoring (2026-12-25; no claim changes)

These were found after the score was recorded. They are observations: no cause is named,
and no claim's score changes.

**The one slow kill and the stalls around it (exact).** Block files carry `t_kill_ns` and
the probe carries `t_ns` on the same clock (`time.monotonic_ns()`, which the scorer also
uses), so these times are exact.

- The 133.7 ms kill was kill 14 of runner 2's block 2 (async), 28.2 s after that block's
  kill 0. The probe's four syncs of 10 ms or more in that block (12.7, 29.7, 38.4 and
  83.9 ms) began 32, 55, 95 and 144 ms after the kill.
- During the election, the survivor that became candidate (replica 1, term 16) logged a
  29 ms loop pass 56.4 ms after the kill, of which 28,985 µs was its meta part (the term and
  vote save).
- Of the run's 9 probe syncs of 20 ms or more, 8 fell 28.2 to 31.8 s after a block's kill 0:
  - runner 2: block 1 (91.4 ms, 0.33 s after kill 16), block 2 (the three above that reach
    20 ms), block 3 (25.9 and 87.6 ms, 0.22 and 0.26 s after kill 15);
  - runner 0: blocks 1 and 3 (33.2 and 23.2 ms, 0.80 and 0.70 s before kill 16).

  The ninth was runner 2's 36.5 ms stall near the end of block 0, 24.2 s before block 1's
  kill 0. None followed block 0's start on any runner.

**What the code does with the meta save under `--raft-fsync-async` (at `85233c1`).**
- `src/server/server_main.cpp:252-253`: the flag sets both `raft_fsync` and
  `raft_fsync_async`, so the store's `fsync` option is on (`src/server/replica.h:195`, 208).
- `src/server/replica.h:1243-1250`: `persist()`, which `loop()` calls on the Raft loop
  thread (`replica.h:286`, 638), saves the term and vote inline through `save_meta` whenever
  either changed, and times it as the pass's meta part.
- `src/raft/file_log_store.h:482-494`: v2's `save_meta` writes the slot, then fdatasyncs it on
  the calling thread when `fsync` is on.
- Only appended entries are synced by the `LogSyncer` thread (`file_log_store.h:6-7`, 146,
  205).

So the slow kill's 29 ms pass was a save that this option leaves on the loop. That is one
pass in one kill, and nothing more is concluded from it here.

**The same window in the earlier runs (from the committed kill lists; no probe).** These
times are seconds from the chaos run's start (each kill's entry in `kills`), not the probe's
clock. The windows and expectations:

- 12-22 (`3d87352`, v1 files; `bench/results/soaks-kills1000-50984031518-{0,1,2}.json`): 3 of
  its 14 kills of 100 ms or more fell 23.9 to 30.6 s into a run: run 1's kill 12 (23.9 s,
  1,065.6 ms) and kill 15 (30.6 s, 145.0 ms), and run 2's kill 15 (29.9 s, 282.3 ms). Those
  are the run's two worst. The expectation is 14 kills spread uniformly over each run's span
  (about 2,000 s, the time of its last kill), times the window's share: a 10 s window
  (22 to 32 s) is about 0.5%, so about 0.07 kills.
- 12-23 (`3e55b61`; `bench/results/raft-files-ab-gha-3e55b61/0{3,4,6}-*/raft-files-ab.json`,
  failover phase, 50-kill groups of about 95 s, the last kill's time):
  - v2: its 13 kills of 100 ms or more fell at 3.2, 14.2, 32.2, 38.8, 40.9, 57.9, 61.1,
    61.4, 67.2, 69.7, 83.2, 84.7 and 87.5 s. One (32.2 s) is at the edge of the 22 to 32 s
    window. Uniform expectation: 13 x 10/95, about 1.4. No start-of-group excess.
  - v1: 8 of its 32 fell in 22 to 32 s (22.2, 24.1, 24.4, 25.4, 26.4, 27.2, 28.7, 30.4 s).
    Uniform expectation: 32 x 10/95, about 3.4.

**What this touches.** No claim's score changes. The README's citation for the header
(12-23: 13 of 600 kills of 100 ms or more with the same server, store and fsync flags) is
about v2 on the MSFT NVMe Accelerator disk, whose slow kills are spread through the group,
so it stands. Whatever the ~30 s event is, the README names nothing until an exploration
says what it is.

**The per-block table's p99.** It uses the scorer's rule, Python's `statistics.quantiles`
default (exclusive method, n=100, the 99th cut). A nearest-rank p99 reads up to 2.1 ms lower
in some blocks; the pooled p99 per arm is the same under either rule.

**Corrections to the observations above (2026-12-25, after review; no claim changes).**

1. The slow kill (kill 14 of runner 2's block 2) was 28.13 s after that block's kill 0,
   not 28.2 s. 28.19 s is when the first probe sync of 20 ms or more after it began
   (the 29.7 ms one), and that start is the lower bound of the 28.2 to 31.8 s window.
2. That block had six probe syncs of 10 ms or more, not four. The four listed are the ones
   around the kill; two more, of 12.6 ms each, began about 829 s after it.
3. "Those are the run's two worst" is wrong as placed after a list of three kills. Of
   12-22's 14 kills of 100 ms or more, 1,065.6 and 282.3 ms are the two worst; 145.0 ms is
   the fourth (150.0 ms, run 1's kill 229 at 450.6 s, is the third).
4. The 22 to 32 s window used for the 12-22 and 12-23 alignments is 10 s wide, measured from
   the chaos run's start, and was chosen after looking at the data. Today's window is 3.6 s
   wide (28.2 to 31.8 s) and measured from each block's kill 0. 12-22's worst kill (23.9 s)
   falls only inside the wider window. So the expectations given (about 0.07, 1.4 and 3.4)
   are arithmetic on a window drawn after the fact, not a test.

**Correction: the Raft files A/B's run date and disks (2026-12-25, after review; no claim changes).**

1. The Raft files A/B cited here was predicted on 2026-12-23
   (`2026-12-23-raft-files-ab.md`), but its three scored runs were made on 2026-12-24. Their
   `createdAt` times in the offload repo were 05:31:07Z (51518343797), 05:53:26Z (51521586800)
   and 06:15:54Z (51524956481). Wherever this file calls that run "12-23", read "the Raft
   files A/B (predicted 2026-12-23, run 2026-12-24)":
   - line 492 ("the 12-23 Raft files A/B");
   - line 544 (the heading "The same configuration on 12-23", "The 12-23 Raft files A/B"
     and "12-23 seeded each gap");
   - line 605 (the alignment list's "12-23" item);
   - line 614 ("12-23: 13 of 600 kills");
   - line 633 ("the 12-22 and 12-23 alignments").
2. All three of that A/B's scored runners had the MSFT NVMe Accelerator v1.0 disk, and only
   one of them had slow kills (`bench/results/raft-files-ab-gha-3e55b61/0{3,4,6}-*/raft-files-ab.json`,
   v2 arm):
   - folder 03, an AMD EPYC 9V74: 13 of its 200 v2 kills at 100 ms or more;
   - folder 04, an AMD EPYC 9V74: 0 of 200;
   - folder 06, an Intel Xeon Platinum 8573C: 0 of 200.

   Its three gated-out draws had Virtual Disk: folders 01 and 02, AMD EPYC 7763, and folder
   05, Xeon 8573C. So line 492's "the disk on which the 12-23 Raft files A/B saw its stalls"
   is a disk all three of its scored runners had; two of those had no slow kill in 200.
   Neither the disk model nor the CPU model separates the runner with slow kills from the
   other two. Line 544 already gave the per-runner counts and disks correctly.
3. That A/B ran through the offload repo (Savi-Swar/offload, ubuntu-latest, gated on the
   disk model), not through this repo's `soaks.yml`.
4. The probe spans given as "about 65 minutes per runner" (line 548) were 66.3, 66.0 and
   68.1 minutes, by the probe files' own first and last records. No rate in this file was
   computed from 65.
5. (Added 2026-12-25, after review.) The list in item 1 missed line 96, "The mechanism, from
   the 12-23 Raft-files A/B": that is the same run, made on 2026-12-24.
