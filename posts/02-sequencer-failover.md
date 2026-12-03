# Sequencer failover: what the first numbers showed

_Draft. The numbers here come from one 20-kill run on a laptop
([chaos-20261203T145236Z.json](../bench/results/chaos-20261203T145236Z.json),
load average 2.8 to 3.5). The roadmap target is a 1,000-kill run on a quiet
machine; that run replaces every number below before this is published._

Each shard of the exchange has one sequencer: the process that decides the
order in which messages reach the matching engine. If it dies, trading on that
shard stops until another process takes over. So the shard runs as three
replicas that agree on the input log with Raft, and the question for this post
is how long trading stops, and whether anything is lost while it does.

## The harness

The chaos harness starts three replicas of one shard. A client submits orders
through the Python SDK, which follows the leader hint a follower returns and
retries on its own. The harness then repeats this 20 times: find the leader,
SIGKILL it, wait for the next order to be accepted, restart the killed process.
At the end it stops everything and checks the logs.

Elections fire after 50 to 100 ms without hearing from a leader (the tick is
5 ms and the timeout is 10 to 20 ticks). fsync is off, which matters for
durability and is stated next to every number.

## What held

| check                                             | result |
| ------------------------------------------------- | -----: |
| orders acknowledged to the client                 | 90,070 |
| acknowledged orders missing from the final log    |      0 |
| orders accepted twice                             |      0 |
| retried orders rejected as duplicates             |     14 |
| replicas with byte-identical input and event logs | 3 of 3 |
| logs reproduced by an offline replay              |    yes |

The duplicate rejects are the retry path working. When a deadline expires the
SDK cannot know whether the order committed, so it resends with the same order
id. If the first attempt did commit, the engine rejects the second as a
duplicate id, and the client learns its order is in.

## How long trading stopped

|        |    ms |
| ------ | ----: |
| median | 89.05 |
| p90    | 126.7 |
| max    | 178.6 |

That is the 14 kills that needed an election, measured from SIGKILL to the
first accepted order. The election timeout dominates it: a follower waits 50 to
100 ms before it campaigns, so a median just under 100 ms is about what the
configuration allows. The spread follows the randomised timeout. The client's
retry backoff (2 ms per attempt, growing to 50 ms) adds to it, and this run did
not separate the two.

## Two things the first run got wrong

**The harness flattered itself.** Six of the 20 recorded failovers took under
half a millisecond, which no election can do. The harness timed the first
acknowledgment received after the kill. When an order had already committed,
the old leader could send its acknowledgment in the instant before SIGKILL
took effect, and the harness counted that as recovery. Including those six, the
median was 84.3 ms; without them it is 89.05. The harness now times the first
success of a call that _started_ after the kill, and a unit test pins that
definition down.

**The cluster held more elections than kills.** Twenty kills should cost 20
elections. The term went from 1 to 45. Twenty-three of the extra elections
happened between kills, and the restarts caused them. A replica that comes back
has to reconnect its gRPC channels. Its election timer can fire before it hears
the leader, so it bumps its term and asks for votes, and the higher term forces
the healthy leader to step down. Each of those is a short outage that no
failure caused.

The fix is Raft's pre-vote. A replica whose timer fires first asks whether it
_could_ win, for a term it does not adopt yet. Peers say no while they still
hear from a leader. Only with a majority of yeses does it bump its term and
campaign. In the simulator, a follower isolated for 400 ticks and then healed
leaves the leader and term alone on all 20 seeds with pre-vote. Without it, the
isolated follower's term climbs past 10 and forces a new term on every seed. Against the real three-process server, three
follower restarts in a row leave the leader and term unchanged; with pre-vote
forced off, the first restart moves the leader.

## What the 1,000-kill run has to show

- Failover under 100 ms at the median, and the p99 reported as measured.
- Zero lost and zero duplicated acknowledged orders over all 1,000 kills.
- Elections between kills near zero, now that pre-vote is in.
- The same checks with fsync on, at whatever cost that has.

## Limits

These are three processes on one machine. There is no network latency between
replicas, no disk contention between them, and no clock skew. A real
deployment puts replicas in different zones, where the round trip alone adds
milliseconds to every commit and the election timeout has to grow with it.
