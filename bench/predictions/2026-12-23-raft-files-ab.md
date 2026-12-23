# Prediction: Raft files v2 against v1 on NVMe runners (appends, rewrites, failover)

Written 2026-12-23, before any scored run. Pushed with the harness
(`scripts/raft_files_ab.py`, `scripts/raft_files_ab_job.sh`), the scorer
(`scripts/raft_files_ab_score.py`), its tests (`tools/tests/test_raft_files_ab_score.py`)
and the power simulation (`scripts/raft_files_ab_power.py`). This text is frozen once
pushed; the outcome goes below it, and corrections go in a dated addendum.

## Why

PR 163 added a second set of Raft files behind `exchange_server --raft-files v2`
(DESIGN.md "Raft files, v2"): `raft.log` kept preallocated with written zeros, so an append
is a write into blocks that exist at an unchanged size followed by `fdatasync`, and
`raft.meta` as two checksummed slots written in place. The aim was the failover tail: 12 of
the 14 kills over 100 ms in the scored failover row (run 50984031518, 2,986 of 3,000) had a
survivor's Raft loop stalled, and the stalls were fsyncs that waited on an ext4 journal
commit. v1 appends to a growing file (every fsync carries metadata) and saves a term by a
rename plus a directory fsync.

Control's decision: main keeps v1 as the default until this A/B scores v2 a **net win**
(the rule below). A miss leaves v1 the default and v2 behind the flag.

What is known before the run, all unscored:

- TBD from the diagnostics.

## What runs

Each scored runner is one offload dispatch on one free 4-vCPU GitHub runner (the default
label, ubuntu-latest):

    offload -L -n -t 60 Savi-Swar/exchange-engine <sha> "bash scripts/raft_files_ab_job.sh"

`<sha>` is the commit that adds this file. The job script first applies the **NVMe gate**:
the CPU must match `9V74|9V45` (AMD EPYC 9V74 or 9V45) and the disk under the work
directory (`/tmp/rfab-work`, findmnt then lsblk's parent device) must have a model naming
"MSFT NVMe Accelerator". Any other runner writes `gate.json` and exits 0 before building:
that dispatch is *gated out* and holds no data. On a runner that passes: apt, a Release
build of `exchange_server` and `replay`, `uv sync` of the SDK, the line `harness: start`,
then `scripts/raft_files_ab.py` with its defaults, which are the scored config:

- **One binary, both arms**: `exchange_server --raft-files v1` or `--raft-files v2`. Every
  other flag is the same in both arms, the snapshot cadence included.
- **Blocks in ABBA order, two cycles**: v1 v2 v2 v1 v1 v2 v2 v1. Each block is one arm and
  runs three phases, each on 3 fresh replicas of shard 0 (2 symbols) in a fresh directory
  on the runner's disk, Raft over TCP, pipelined, `--raft-fsync`:
  - **steady**: 5 ms tick, the server's snapshot cadence (`--snapshot-every` 100,000, so
    no image and no log rewrite in 30 s), the chaos client (one call in flight, each order
    cancelled 64 acknowledgements later) for 30 s. Then each replica's Info
    (`raft_stages`: pass, append, rewrite, and on v2 fdatasyncs, extensions,
    extension_stalls) and each Raft loop pass of 20 ms or more
    (`EXCHANGE_RAFT_SLOW_PASS_MS=20`, split into its parts).
  - **rewrite**: the same with `--snapshot-every 40` and a 10 ms tick (PR 163's loop-time
    config: an image and a log rewrite every 40 entries, so on v2 a spare of several MiB
    written and synced each time) for 15 s.
  - **failover**: `exchange_sdk.chaos.run`, 50 leader kills (SIGKILL, restart 0.5 s
    later, 1 s apart), `--raft-fsync`, 5 ms tick, the server's snapshot cadence, slow passes
    on; per kill the failover (kill to the first success of a call started after it) and
    election times and each survivor's slow passes from 500 ms before the kill to the
    failover; and the run's check (nothing acknowledged lost, accepted twice or reordered;
    replicas identical; logs replay identically).
- The raw result is written atomically (a temporary file, then a rename) after every
  block, `"partial": true` until the last block is in. The run takes about TBD minutes.

The scorer:

    python3 scripts/raft_files_ab_score.py build OUT.json --commit <sha> DIR ...
    python3 scripts/raft_files_ab_score.py check OUT.json

Each DIR is one dispatch's artifact directory as `offload wait` downloads it, in dispatch
order, with `run.json` beside it: `gh api repos/Savi-Swar/offload/actions/runs/<id>`,
saved after the run ends. Every dispatch at `<sha>` is listed, gated out or not.

## How a figure is read

Pairs are formed within one runner by arm order: in v1 v2 v2 v1 v1 v2 v2 v1 the
**v1-first** pairs are blocks (0, 1) and (4, 5), the **v2-first** pairs (3, 2) and (7, 6).
A **ratio** is v2 / v1 of one figure in one pair; the scored ratio of an order is the
geometric mean of that order's 6 pair ratios (3 runners x 2 pairs). **Every ratio claim
must hold in each order separately**, so a drift across the run (the disk filling, the
runner's neighbours) cannot make a gain: it would favour one order and cost the other.
A **count** (slow passes, failovers over 100 ms) is summed over an order's v1 blocks and
its v2 blocks across the runners; "no worse" means v2's sum is at most v1's plus the
larger of 3 and half of v1's, in each order.

- *Append mean*: one phase's `append` stage pooled over its 3 replicas, sum_ns over count
  (exact). On v1 an append is write + fsync; on v2 pwrite + fdatasync (and the rare inline
  extension).
- *Rewrite mean*: the `rewrite` stage the same way (the loop's whole `replace_log`).
- *Slow pass* (exact, from the slow-pass lines): a Raft loop pass of 20,000 us or more
  (`pass_us`, its own duration; a late wake does not count) that woke at or after the
  phase's load started (`t_ns` >= `t_load_ns`), attributed to its largest named part.
  *Append-dominated*: append_us or extend_us (a wait for, or an inline, extension is
  append time on v2); *rewrite-dominated*: rewrite_us.
- *Failover median*: the median of the block's 50 failover times; *over 100 ms*: how many
  of them exceed 100 ms. *Append-stall kills*: kills where any survivor logged an
  append-dominated slow pass from 500 ms before the kill to the failover.
- Medians and tails from Info histograms (powers of two) are reported in the outcome, not
  scored.

## Claims

TBD

## The net-win rule (pinned)

v2 becomes main's default only if **NW** holds; otherwise v1 stays the default and v2 stays
behind `--raft-files v2`. NW is computed by the scorer (`NW_net_win`) from the figures
above, and is true only when all four parts hold:

1. **Safety (S)**: every block of every runner is safe.
2. **Appends no worse**, in each order: the steady phase's append-mean ratio is at most
   **1.10**, and the steady phase's append-dominated slow passes are no worse (the count
   rule above).
3. **Failover no worse**, in each order: the failover-median ratio is at most **1.05**,
   and failovers over 100 ms and append-stall kills are each no worse.
4. **A gain**, in each order, in at least one of: the rewrite-mean ratio at most **0.80**;
   rewrite-dominated slow passes halved (v2 at most half of v1, with v1 at least 4); the
   steady append-mean ratio at most 0.80; append-dominated slow passes halved; the
   failover-median ratio at most 0.80; failovers over 100 ms halved.

So **rewrites alone cannot pass it**: a rewrite gain counts only if appends and failover are
within their margins. The margins are wider than the measurement's noise (Power) and
narrower than any change a user would call a regression of the failover row (median
65.8 to 68.3 ms there; 5% is about 3 ms).

The rewrite phase's appends are scored (claim A3) but are **not** in part 2. That phase
rewrites the log every 40 entries, about 2,500 times the server's default cadence, and on v2
each rewrite makes the extender write and sync a spare of several MiB beside the appends;
it measures what a rewrite costs the appends around it, not what an append costs at the
cadence a deployment runs. Part 2 uses the steady phase, which runs at that cadence, and
part 3 the failover phase, which does too.

## Runners, dispatches and failures (named before the run)

- **Three scored runners**, from **at most 12 dispatches** at `<sha>`, one in flight at a
  time. Every dispatch is listed to the scorer in dispatch order, and each is one of:
  - *gated out*: the gate refused the runner (`gate.json`, no `harness: start`). It holds
    no data and counts toward the 12.
  - *infra*: no `gate.json` and no `harness: start` (apt, the build or `uv sync` failed,
    or the runner died before the harness). Replaceable; counts toward the 12.
  - *scored*: the log has `harness: start`. **The first three scored dispatches are the
    scored runners, whatever happens after that line**: a crash, a hang to the 60-minute
    limit, a missing or partial raw file, a block that does not summarize. Any of those on
    any of the three fails the gate, and every claim is false. No scored dispatch is
    re-run or replaced, and no fourth is made.
- If 12 dispatches give fewer than three scored runners, the prediction is unscored: every
  claim false, the outcome says so, and v1 stays the default.
- **The run's API record** (`gh api repos/Savi-Swar/offload/actions/runs/<id> >
  run.json`, as PR 168 does), for every dispatch, gated out or not: `id` is the run,
  `run_attempt` is 1 (no re-run of a job), `path` is `.github/workflows/run.yml`,
  `head_branch` is `main`, and `display_title` ends with
  `Savi-Swar/exchange-engine@<sha>`. `head_sha` is the offload repository's own commit,
  kept and not compared. offload.json's `commit` must be `<sha>`.
- **The scorer's gate**: three scored runners within 12 dispatches, no dispatch of
  another class (a `gate.json` beside a raw file is malformed), every record above, and
  for each scored runner a complete raw file (`partial` false, schema 1, commit `<sha>`,
  the run's id and attempt 1, the scored arguments, the ABBA order, a CPU matching the
  gate and a disk model naming "MSFT NVMe Accelerator", 8 blocks, each summarizing: 3
  replicas per load phase with their stages and slow passes, something acknowledged, the
  failover lists and check). Anything else makes every claim false. A missing, truncated
  or mistyped field never crashes the scorer.

## Power

TBD

## Exploration (unscored)

TBD

## Limits, known before

- **One disk family.** The gate scores only EPYC 9V74/9V45 runners with the "MSFT NVMe
  Accelerator" disk, the family on which the survivor stalls were most common in
  exploration. A net win there says nothing about other runners or about production
  disks; a miss there does not mean v2 is slower everywhere.
- **Three replicas share one disk.** Every replica's fsync goes to the same device, as in
  every replicated measurement in this repository. On separate machines the jbd2 commits
  of one replica would not delay another's.
- **No jbd2 trace.** The A/B measures loop time and failover, not the journal. Whether v2's
  appends commit the journal is inferred from timings, not observed (bpftrace is out of
  scope).
- **Kills, not power cuts.** The failover phase SIGKILLs a replica; nothing here tests what
  a power cut leaves (DESIGN.md "Raft files, v2" says what v2 claims there).
- **The rewrite phase is a stress config.** A rewrite every 40 entries is about 2,500 times
  the server's default cadence (100,000). It is scored (claims A3, R1, R2) but sits
  outside the net-win rule's non-inferiority checks, for the reason given there.
- **Histogram resolution.** Info stage histograms are powers of two (bucket b is
  [2^(b-1), 2^b) us), so medians and tails from them are read to a factor of two. The
  ratio claims use the exact means (sum over count); the tail claims count slow passes,
  exact from the slow-pass lines.
- **The client is one call in flight.** The load is about TBD orders a second, far below
  the replicated ceiling: the A/B measures latency under light load, where a single sync
  stall shows, not throughput.
