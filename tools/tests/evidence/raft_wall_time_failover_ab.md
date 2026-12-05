# Evidence: failover before and after wall-time election timing (Actions)

Run [47465281109](https://github.com/Savi-Swar/exchange-engine/actions/runs/47465281109),
2026-12-05 02:04Z. These are two jobs of one matrix on GitHub-hosted Linux runners
(`Linux-7.0.0-1020-azure-x86_64`), each a Release build followed by
`uv run chaos --kills 30 --seconds-between 1.0 --restart-after 0.5`. The setup is
3 replicas with a 5 ms tick, an election timeout of 50 to 100 ms, and no fsync.
Each kill waits for the previous one's rejoin.

|                                                                      | before: main c7d109f | after: this branch 48b631c |
| -------------------------------------------------------------------- | -------------------- | -------------------------- |
| failover median (ms)                                                 | 99.1                 | 79.0                       |
| failover mean (ms)                                                   | 97.1                 | 86.7                       |
| failover p90 (ms)                                                    | 119.5                | 119.7                      |
| failover min / max (ms)                                              | 62.4 / 142.4         | 61.1 / 165.9               |
| rejoin median / p90 (ms)                                             | 390.7 / 555.4        | 396.2 / 564.5              |
| extra elections (between kills, within failovers)                    | 0, 0                 | 0, 0                       |
| lost acknowledged / duplicate accepts                                | 0 / 0                | 0 / 0                      |
| events and inputs identical across replicas; logs replay identically | yes                  | yes                        |
| 1-minute load before / after the run                                 | 1.2 / 2.5            | 1.4 / 2.2                  |

Failover is measured from the kill to the first success of a call started after
the kill.

The per-kill failovers cluster near 62, 80, 98 and 119 ms, roughly 20 ms apart,
which matches the client's retry spacing. The before and after samples differ
mainly in how many land in the lowest cluster (7 of 30 before, 13 of 30 after). In
a permutation test (20,000 shuffles), the difference in means (10.5 ms) gives
p = 0.12. The difference in medians (20.1 ms) gives p = 0.03, but a median moves a
whole cluster at a time on samples like these. The run comes from one job per
side.

Reading: on a host that wakes on time, the change does not slow failover or add
elections, and it does not affect consistency. A ~10 ms improvement is possible
but not shown by this run. The change targets hosts whose timers are coalesced,
which `tests/raft_host_clock_test.cpp` covers in simulation. These runners do
not coalesce.
