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
