# Prediction: can one runner carry the 100M week, now that the load gate is gone? (written before the runs)

Written 2026-12-09 before two compete-week runs are dispatched on main
(`d3960b9`). Each is one 600 s day of 200 bots on a 4-vCPU runner. The
results will be compared against this, whichever way they come out.

## Why this comes before splitting jobs

The 100M week needs 794 messages/s over 7 days of 18,000 s; the workflow's
defaults give about 500/s, so about 63M. Those defaults (mm, noise and
vanish 300 ms, FIX traders 450 ms, flooders 5 orders every 600 ms) were
three times the earlier think times, sized so the 1-minute load stayed near
the CPU count. Since PR 73 the day's limit is busy CPU from `/proc/stat`
(median over 0.9 x the CPU count, 3.6 of 4), because the load did not measure
CPU. On the 200-bot day of PR 73's run 48168966469 the busy-CPU median was
1.74 of 4 at 499 messages/s, with no incidents.

Two ways to more messages:

- **Rate:** shorter think times on the same single runner per day. No code
  change, 7 jobs, one venue per day as now.
- **Split:** more runners per day. Splitting the 200 bots across runners would
  put them on different venues that do not trade with each other, which is not
  a 200-bot competition. The split that keeps the competition is by session:
  each day becomes 2 sessions, each on its own runner with the whole
  population on a fresh venue (as each day already is), 14 jobs. That needs
  planner, harness and merge changes.

Rate is tested first because it costs no code and, if it holds, is the
stronger result: one venue at the target rate.

## The runs

Same workflow and inputs as the 200-bot days above (`compete-week`, dispatch,
`days=1`, `day_seconds=600`, `incidents_fail=false`), changing only
`think_ms`:

- **R60:** every think time x 0.6: `mm=180,noise=180,vanish=180,fix=270,flood=360`.
- **R50:** every think time x 0.5: `mm=150,noise=150,vanish=150,fix=225,flood=300`.

99% of the orders on the 499/s day came from these five kinds (mm 50%, FIX
20%, noise 17%, flood 11%, vanish 2%), so messages should scale with
1/think time while the venue keeps up.

## Expected

| | R60 | R50 |
|---|---|---|
| messages/s | 780 to 840 | 930 to 1,010 |
| busy-CPU median (of 4) | 2.4 to 3.2 | 2.8 to 3.6 |
| `cpu_busy.over_limit` | no | no (about one in three that it is) |
| incidents | none (about two in three) | none (about even) |
| badfix clean-session answer, max | under 600 ms | under 1,500 ms |

Reasons: busy CPU should grow about in proportion to messages from 1.74 at
499/s, less a fixed part (samplers, harness, idle bots). The incident risk is
the FIX gateway's latency: the badfix clean-session check must be answered
within 1.5 s. It took 0 to 155 ms on the three 500/s days and failed all 8
times at 1,360/s (run 48055683838, think times 100/150/200 ms).

## What decides the week

- The week runs at R50 if R50 is incident-free, not `over_limit` and at least
  860 messages/s (8% over 794); else at R60 under the same conditions.
- If neither qualifies, the week needs the session split above, at the
  current defaults (about 7 x 2 x 18,000 s x 500/s = 126M).
- The chosen think times become the workflow defaults in one PR, with the
  stale `THINK_REASON` text replaced. Then the full 7-day week runs and its
  merged result is committed.

## Falsified if

- messages/s at R60 or R50 fall below 90% of the 1/think-time scaling
  (under 750/s at R60 or 900/s at R50): the venue does not keep up, and the
  rate path is closed whatever the incidents;
- or busy CPU is over the limit at R60: one runner cannot carry the target
  rate, and the split is required.

## Results of the first round (added after both runs reported; nothing above changed)

Timing: this file was committed at 00:53:38Z (`531adad`); R60 was dispatched
at 00:53:52Z and R50 at 00:53:58Z, both on `d3960b9`, both 4-vCPU runners.
Results: `bench/results/week-day-48200101661.json` (R60) and
`bench/results/week-day-48200116824.json` (R50).

| | R60 predicted | R60 | R50 predicted | R50 |
|---|---|---|---|---|
| messages/s | 780 to 840 | 776 | 930 to 1,010 | 936 |
| busy-CPU median (of 4) | 2.4 to 3.2 | 2.67 | 2.8 to 3.6 | 1.97 |
| `cpu_busy.over_limit` | no | no | no | no |
| incidents | none | 8 | none | 7 |
| badfix clean-session answer, max | under 600 ms | 508 ms | under 1,500 ms | 261 ms |

Every log replayed identically and all 184 account-days reconciled in both.

- **Rate:** R50 landed inside its band; R60 came in 4 below its band, and
  under the 794/s the week needs. Neither falsification condition on rate was
  met (750 and 900 were the floors).
- **CPU:** under the limit in both. R50's busy CPU came in below its band,
  under R60's at 20% more messages: the venue's processes took 0.80 cores on
  R50's runner and 1.09 on R60's, so the two runners differed in cost per
  message by more than the rate did. The CPU model is not recorded.
- **Incidents (wrong):** all 15 are one case. The badfix bots' 1 MB FIX order
  (the `oversized` case) went unanswered within its 1.5 s wait on 8 of 8 bots
  at R60 and 7 of 8 at R50; on the three 500/s days it was answered every time
  (an execution report). Every other badfix case and every clean-session
  check was answered.

Cause: the gateway reads at most 8 KB per connection per poll pass and had no
limit on a message's declared length, so it buffered the 1 MB order over
about 128 passes before it could answer. The cases run at the start of the
day, when the gateway is busiest (its first 10 s windows on R50: 80% busy, the
longest pass 114 ms), so 128 passes outlast 1.5 s once passes grow. The
clean-session orders answered in 142 to 508 ms, so the Submit itself was not
the delay.

## Change to the plan, and the second round (written before it runs)

The rule above sends the week to the session split when neither round
qualifies. I am not following it yet: the incidents are one gateway defect,
present at any rate (a peer could make a session buffer without limit), and a
split would only keep the rate low enough to hide it. The fix is its own PR,
branch `claude/fix-max-msg-bytes` (`cf42672`): a message whose BodyLength
passes `--max-msg-bytes` (64 KiB) ends its session at the header, so the
oversized case is answered with a closed connection in one pass.

**R50 again on `cf42672`**, same inputs as R50 above. Expected:

- the oversized case `closed` on all 8 badfix bots, no case unanswered;
- messages/s 900 to 1,010 (a different runner);
- busy-CPU median under 3.6, not `over_limit`;
- no incidents (about two in three: the rate is new territory for a full day,
  and only one 600 s day at it has been seen).

If it is incident-free, not `over_limit` and at least 860 messages/s, the
week runs at R50 once the fix is on main. If it has incidents of any other
kind, those are the next thing to look at, and the session split stays the
fallback.

## Results of the second round (added after the run reported)

The section above was committed at 01:27:56Z (`792af6a`); R50 on `cf42672`
was dispatched at 01:28:42Z (run 48205155723,
`bench/results/week-day-48205155723.json`, a 4-vCPU runner).

| | expected | R50 on `cf42672` |
|---|---|---|
| oversized case | `closed` on all 8 | `closed` on all 8 |
| cases unanswered | none | none |
| messages/s | 900 to 1,010 | 945 |
| busy-CPU median (of 4) | under 3.6 | 1.99 (p90 2.58) |
| incidents | none | none |

Every log replayed identically and all 184 account-days reconciled. The
gateway's log has the 8 refusals ("BodyLength over the limit"). The
clean-session checks were answered in 89 to 699 ms, all within 1.5 s.

Every prediction of this round held. The day qualifies for the week under
the rule above: incident-free, not `over_limit`, 945 messages/s against the
860 required. At 945/s a day of the week's 14.29M messages takes about
15,100 s, inside the 18,000 s cap.

## What comes next

- the gateway fix merges (its own PR);
- then one PR makes R50 (`mm=150,noise=150,vanish=150,fix=225,flood=300`)
  the workflow's default think times and replaces the stale `THINK_REASON`
  text;
- then the full 7-day week runs on main, and its merged result is committed.

Limits: one 600 s day per setting, each on a different runner, and the R50
days have only been seen for 600 s, not 15,000 s. The full week is the test
of the whole day.

## Sources for numbers not in the committed results (added after the merge)

- 1,360 messages/s at think times 100/150/200 ms:
  `bench/results/compete-diag-48055683838.json` (`msgs_per_s`).
- The gateway at 80% busy and its 114 ms longest pass in R50's first 10 s:
  run 48200116824, artifact `day-0`, `dbg/fix_gateway.err`, the second stats
  line (`busy_ms 7982`, `window_ms 10006`, `loop_max_ms 114`).
- The 8 refusals: run 48205155723, artifact `day-0`, `dbg/fix_gateway.err`,
  eight lines "BodyLength over the limit".

R50 (`mm=150,noise=150,vanish=150,fix=225,flood=300`) became the workflow's
default think times in the PR after this one.
