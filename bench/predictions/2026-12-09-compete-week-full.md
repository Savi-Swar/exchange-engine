# Prediction: the full 100M compete week at R50 (written before the run)

Written 2026-12-09 before the week is dispatched on main `9f411ac`, with the
workflow's defaults as merged in PR 77. That means 7 days of 200 bots, one
4-vCPU runner per day, the R50 think times, a 100M target (14,285,715
messages per day), an 18,000 s cap per day, and incidents failing the run.
The result will be compared against this, whichever way it comes out.

## What is known

- R50 on the gateway fix: one 600 s day at 945 messages/s, no incidents, a
  busy-CPU median of 1.99 of 4 (`bench/results/week-day-48205155723.json`).
  R50 on main before the fix ran at 936/s, so the rate varies by a few percent
  between runners.
- No day has run longer than 600 s at any think times since the week was
  sized. The longest days recorded are the 600 s ones.

## Expected

| | expected |
|---|---|
| days with a result | 7 of 7 |
| each day ended by | the message cap (14,285,715), not the time cap |
| messages/s per day | 900 to 1,000 |
| wall time per day | 14,300 to 15,900 s |
| week messages | 100.0M (7 x 14,285,715, plus at most a few thousand past each cap) |
| busy-CPU median per day | 1.7 to 2.7 of 4, no day `over_limit` |
| logs replay identically, accounts reconcile | every day (1,288 account-days) |
| incident-free week | about 55% |

Why only 55%: each day runs 25 times longer than anything measured at this
rate. Anything that grows with time (bot or gateway memory, a queue, a counter,
log disk) has not been tested. The incidents I would expect first are a
straggler at the day's end or a bot that raised. They would most likely come
from the Python singles, the processes with the least headroom.

## Falsified if

- any day ends by the 18,000 s time cap: the rate did not hold over a long
  day, and the week misses 100M;
- or any day is `over_limit`: one runner cannot carry the rate for a full day.

Incidents of a new kind do not falsify the sizing. They are findings, recorded
with their cause, and the week is rerun after each is fixed.

## Outcome: run 48212054141 (main 9f411ac, finished 2026-12-09 06:46Z)

Merged result: `bench/results/week-48212054141.json`. Day 5's own
result, with its badfix health times: `bench/results/week-day-48212054141-day5.json`.

| | expected | measured | |
|---|---|---|---|
| days with a result | 7 of 7 | 7 of 7 | held |
| each day ended by | message cap | message target, all 7 | held |
| messages/s per day | 900 to 1,000 | 899 to 941 | held but for day 4 (899) |
| wall time per day | 14,300 to 15,900 s | 15,183 to 15,900 s | held |
| week messages | 100.0M | 100,053,282 | held |
| busy-CPU median per day | 1.7 to 2.7, none over | 2.03 to 3.14, none over 3.6 | range missed (days 3 and 5: 2.90, 3.14); limit held |
| replay identical, accounts reconcile | every day | every day (184 per day) | held |
| incident-free week | about 55% | no: 8 incidents, all day 5 | |

Neither falsifier fired: no day hit the time cap and no day was over_limit.
**The sizing holds.** One 4-vCPU runner per day carries the 100M week at R50.

The busy-CPU range was too narrow. The 600 s day that set it ran 1.99 of 4.
Runners differ: day 5 averaged 2.3 ms per gateway Submit against 0.9 to 1.7 ms
on the others, ran 18% idle over the day against 43% on day 0, and spent its
first 8 minutes 1 to 6% idle. (The runner's CPU model is not recorded, so
"slower runner" is inferred from these numbers.)

The incidents: all 8 badfix bots on day 5 reported "FIX gateway did not
serve a clean session after malformed ones".
- Every malformed case was answered as designed.
- The clean session's order was answered, but in 1,874 to 2,089 ms against
  the 1.5 s deadline.
- The cases run at t=0 (`badfix_delay_s` 0), inside the launch of 200 bots.
  The other six days answered in 121 to 933 ms at the same moment.
- PR 51 named this launch-burst cause in run 48055683838 and added
  `--badfix-delay-s`, but the workflow default stayed 0.

The fix is the workflow default of 300 s (the PR after this run). After it,
the whole week reruns, not day 5 alone, so all seven days run under one
config. The rerun's prediction is below, written before its dispatch.

Also found: compete-merge doubled the day prefix ("day 5: day 5: ...").
Fixed in the same PR.

## Prediction for the rerun (written before its dispatch)

The same week runs again on main after the badfix-delay PR. The defaults are
unchanged except one: the badfix cases start 300 s into each day, after the
launch burst.

| | expected |
|---|---|
| days ended by the message target | 7 of 7 |
| messages/s per day | 880 to 1,000 (widened: run 1 had 899 to 941) |
| busy-CPU median per day | 1.8 to 3.3 of 4, none over 3.6 (widened: run 1 had 2.03 to 3.14) |
| badfix health checks within 1.5 s | 56 of 56 |
| badfix health_ms | under 1,000 on every day |
| incident-free week | about 75% |

The reason for 56 of 56: the 300 s mark is after the launch. On the slowest
runner of run 1 (day 5), the gateway's longest poll pass in its stats lines
was 52 to 58 ms. A clean Logon and one order then need a few passes, not
1.5 s.

Why only 75%: day 5's runner was still 3 to 6% idle at 300 s. The other
untested causes from the first prediction remain (anything that grows over a
long day).

Falsified if a badfix health check misses 1.5 s at 300 s on a day that is
not over_limit. Then a new session waits on a loaded gateway well past one
pass, and that is a gateway finding, not a launch effect.

The 1.5 s deadline stays as it is. Any health_ms over 1,000 in the rerun is
reported as close to the deadline, even if no check fails. Day 5 of run
48212054141 stays in the record as a measured result: on a slow runner (Submit
averaged 2.3 ms against 0.9 to 1.7 ms on the other days), during the launch
burst, a clean FIX session after malformed ones took 1.9 to 2.1 s. The 300 s
delay moves the check out of the launch; it does not change that answer.
