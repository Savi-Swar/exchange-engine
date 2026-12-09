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
