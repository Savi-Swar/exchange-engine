# Prediction: the chaos soak's downtime is the leader's fsync (written before any run)

Written 2026-12-08, before the instrumented run and before the change it
predicts was compiled. The results go in `bench/results/` and are compared
against the numbers here, whichever way they come out.

## Data

The 48 h chaos soak (`soaks` run 47665219474, commit `0e0aaa3`, fsync on, 10
segments, one 4-vCPU runner each, each replica's log on its own loop-mounted
ext4 image on the runner's `/mnt`) had 33 down windows in 172,853: 99.981%
against a 99.99% target, longest outage 6.55 s.
`bench/results/chaos48-election-churn-47665219474.json` splits it by segment:

- All 33 down windows and 82 of the 88 outages are in segments 4 and 7.
- Those two elected a new leader between faults 6,167 and 9,114 times, about
  600 and 1,000 per half hour from the first half hour to the last, after
  every kind of fault equally. The other eight did so 0 to 162 times and had
  0 down windows in 138,289.

So the downtime is not a fault the harness injects. It is elections with no
fault, on 2 of 10 runners. The artifacts hold no disk or loop timing, so why
those two is not known.

## Hypothesis

The Raft loop persists before anything leaves the node: `persist()` writes
the new entries and calls fsync, then the heartbeats and AppendEntries go out
(`src/server/replica.h`). While that fsync runs the leader is silent. The
followers time out after 50 to 85 ms of silence, measured on their own
clocks; the adaptive timeout stretches only with a node's own late passes,
and a follower waiting for a stalled leader is not late. So one leader fsync
longer than the election timeout costs the leader its seat, and a runner whose
disk does that every few seconds elects all day.

## Predictions

1. **Instrumented run, fsync on the loop as today** (10 runners, 0.4 h each,
   with an fsync probe on `/mnt` every 0.1 s and each replica's loop lateness
   per quiet period). 1 to 3 of the 10 runners have more than 500 quiet-period
   elections per hour (the 48 h run had 2 of 10 above 1,000). On those
   runners the probe has fsyncs over 50 ms at a rate of the same order as
   the elections, and a quiet period with an election has a late leader loop
   (6 or more ticks) at least 5 times as often as one without. On the other
   runners the probe has almost none over 50 ms. With a true rate of 2 in 10
   there is an 11% chance no runner of the 10 churns; then the run says
   nothing and is repeated.
2. **A/B on one runner at a time** (`chaos_fsync: ab`: each runner runs half
   its time with `--raft-fsync` and half with `--raft-fsync-async`, same seed,
   order alternating by segment). On a runner where the sync half has more
   than 100 quiet elections per hour, the async half has under a tenth as
   many, and no down window where the sync half has some. On a runner whose
   sync half is quiet the two halves do not differ. Acknowledged orders per
   half are within 5% of each other on every runner.
3. **Leader kills with fsync on** (3 x 1,000 on Actions, `/mnt` directly, no
   loop device). I do not have a number to predict from: the only fsync-on
   kill runs are two 50-kill runs on the Mac on an older commit (medians 90.8
   and 88.6 ms). Guess: the median is within 15 ms of the fsync-off 65.5 to
   65.9 ms, and more than 6 of 3,000 exceed 100 ms.

## What would refute it

- The churning runners' probes show no slow fsyncs and their leaders' loops
  are not late: the cause is something else (CPU steal, the loop device
  itself, the network path) and taking fsync off the loop is the wrong fix.
- The async half churns as much as the sync half on the same runner.

## What the change does not cover

- `write()` stays on the loop. If a buffered write waits for the journal
  commit the other thread's fsync started, the loop still stalls, only less
  often. The A/B shows whether any churn is left.
- The term and vote (`raft.meta`), a snapshot and a rewritten log are still
  synced by the loop.
- A frozen filesystem (the `disk` fault) blocks the loop's `write()`, so a
  leader on a frozen disk is deposed as before. That is intended.

## Results (added 2026-12-08, after the runs)

No separate instrumented run was made. The A/B's fsync-on halves (10 runners,
0.4 h each, probe on) are the run prediction 1 describes.

Files: `bench/results/soaks-chaos-ab-48079182533.json` (A/B, commit `58303b5`,
the 20 halves beside it) and `bench/results/soaks-kills1000-48072445941.json`
(kills, commit `e40da1f`, three run files beside it).

**Prediction 1, fsync on the loop: partly right.**

- "1 to 3 of the 10 runners have more than 500 quiet-period elections per
  hour": 1 did, with 3,777.8 per hour (701 elections in 668 s of quiet time).
  A second had 241.2 per hour, three more had 11.5 to 34.0, five had none.
- "On those runners the probe has fsyncs over 50 ms at a rate of the same
  order as the elections": on that runner 622 probe samples were over 50 ms in
  the 0.4 h half, about 1,555 per hour against 3,778 elections per quiet hour.
  Same order. The other nine had 0 to 28; the 28 were on the runner with 241
  elections per hour.
- "a quiet period with an election has a late leader loop at least 5 times as
  often as one without": wrong on the churning runner. All 153 of its quiet
  periods with an election had a late leader loop, and so did 48 of its 67
  without one: 100% against 72%, 1.4 times. Its leader was late nearly all the
  time, so lateness does not separate its periods. Over the ten runners
  together it holds: 176 of 176 periods with an election had a late leader
  loop against 173 of 2,007 without (8.6%), and no election happened in a
  period with neither a late loop nor a slow probe fsync.

**Prediction 2, the A/B: held on every count.**

- Runners whose fsync-on half had more than 100 quiet elections per hour (two:
  3,777.8 and 241.2): the half with fsync off the loop had 0 on both. In all,
  758 quiet elections on 5 runners with fsync on the loop and 0 on any runner
  with it off.
- Down windows: 2 of 14,430 with fsync on the loop, both on the churning
  runner; 0 of 14,441 with it off.
- Runners whose fsync-on half was quiet (five): 0 elections in both halves.
- Acknowledged orders per half: the two halves of a runner were at most 1.24%
  apart (ratios 0.991 to 1.012).
- The disk was as slow in the halves with fsync off the loop: the churning
  runner's probe had 683 samples over 50 ms in that half (622 in the other),
  133 of its 216 quiet periods held a slow probe fsync, and no leader loop ran
  late in any of them. That is the control for the order of the halves (this
  runner ran fsync on the loop first).
- 0 acknowledged orders lost and 0 accepted twice in all 20 halves.

Neither refuting outcome happened: the churning runner's probe did show slow
fsyncs and its leader's loop was late, and the half with fsync off the loop
did not churn.

**Prediction 3, leader kills with fsync on the loop: half right, half wrong.**

- "the median is within 15 ms of the fsync-off 65.5 to 65.9 ms": 64.9, 66.2
  and 67.4 ms. Right, and closer than guessed.
- "more than 6 of 3,000 exceed 100 ms": 0 did (maxima 95.9 to 97.5 ms).
  Wrong. A survivor's loop was late in 3 of these 3,000 kills and never by 6
  ticks; in the fsync-off runs it compares with (run 47753044131, the same
  Raft code) it was late in 14 kills, 5 of them by 6 ticks or more, and those 5
  were the slow ones. So the kill tail follows the runner's stalls, and these
  runs give no sign that fsync on the loop lengthens a failover when the disk
  is the runner's `/mnt` directly. They say nothing about a loop device or a
  slow disk: the kills job runs no fsync probe, so the fsync times of these
  three runners were not measured.

**What the runs do not show.**

- Availability at the 99.99% target. 14,441 windows with none down bound the
  down rate below 3 in 14,441 at 95% (the rule of three), which is 99.979%
  and no better. The rule assumes independent windows, and down windows
  cluster by runner (all 33 of the 48 h run's were on 2 of its 10 runners), so
  the real bound is weaker still. The halves with fsync on the loop had 2 down
  in 14,430, which is 99.986% and above that bound: the windows do not
  separate the two modes, the elections do. Prediction 4 below is the run
  sized to show it; its result has to name the runners with a down window
  beside any bound.
- One count is off by one against the stored samples. The 133 quiet periods
  with a slow probe fsync on the churning runner (152 pooled) are each half's
  own count, made on unrounded sample times. Recounting from the times the
  files store, rounded to 2 places, gives 134 and 153: one sample sits on a
  period's boundary. No claim here depends on it.
- Why some runners' disks are slow. The probe says they are; nothing here
  says what on the runner causes it.
- One runner churned hard. The claim "fsync off the loop removes the churn" on
  a badly slow disk rests on that runner and on the one with 241 per hour.

## Prediction 4 (written 2026-12-08 before its run): 10 h with fsync off the loop

`soaks` with `suites=chaos48`, `chaos_fsync=async`, 10 segments of 1 h on
`main` after PR 53. About 36,000 one-second windows.

- Quiet-period elections: 0 on at least 9 of the 10 runners and fewer than 10
  in all (the 48 h run with fsync on the loop had 15,281 on two runners).
- Down windows: 0 or 1. With 0, the 95% bound is 3 in 36,000, so availability
  is shown above 99.99%; with 1 it is not shown (the bound is then about
  99.987%) and the result says so.
- Outages (calls failing for over 1 s inside a fault, without a whole window
  down): some, each within 3 s after a pause, partition or leader kill. The
  A/B's halves with fsync off the loop had 2 in 4 h, so about 5 here, and
  between 0 and 15.
- 0 acknowledged orders lost, 0 accepted twice.

Refuted if a runner has more than 100 quiet elections per hour with fsync off
the loop, or if there are 2 or more down windows outside a fault.
