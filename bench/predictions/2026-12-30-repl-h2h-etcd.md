# Replicated order entry against etcd on one runner, written before any scored dispatch

Written 2026-12-30 and finished 2026-12-31, before any scored dispatch. The runs that came
first (CI-equivalents, unit, memory check, blind) are listed under "Runs before this file".
None of them printed a rate or a latency of either system; that section also says what one
failed run's public log exposed all the same, and where the probabilities below were
recorded before it. The scorer is `scripts/repl_h2h_score.py`,
its rules are `scripts/repl_h2h_rules.py`, and their constants are this file's numbers. The
result goes in `bench/results/repl-h2h-etcd-*.json` and under `## Results` below, whichever
way it comes out. Nothing above `## Results` is edited after this file is pushed.
Corrections go in a dated addendum. Where this text and the scorer disagree before the
scored run, the scorer moves to the text's strictest reading.

## What this is, and what it is not

This repo's Raft-replicated order entry has never been set beside another replicated
system. This is its first external baseline: **etcd v3.7.5**, three members, against three
of this repo's replicas of one shard, in the same job on the same runner, one after the
other, both with fsync on, driven by one client. The figure is the highest rate of
acknowledged writes per second with p99 response time under a bound chosen before any data.

What it does not show, and no sentence about the result may suggest:

- Not a network. All six servers and the client share one 4-vCPU runner and talk over
  loopback. A real deployment's replication is bounded by its links; here it is bounded by
  four shared cores.
- Not three disks. The three members of either system sync to one shared virtual disk.
- Not the same state machine. etcd keeps a versioned key-value store (an in-memory index
  and a bbolt file); this repo matches orders and writes an event log. etcd does work per
  write that this repo does not (revisions, leases, watches, the backend), and the reverse.
- Not the same language or runtime. C++ against Go.
- Not etcd tuned. etcd runs on its defaults apart from the one flag named below.
- Not this repo's whole order flow. The writes are New limit orders only: no cancels, no
  replaces. Our side therefore does no cancel lookups, and its books only grow for the
  length of a rung (as etcd's keyspace does: one new key per write).
- Not open-source consensus systems in general. Every claim is against etcd v3.7.5 as run
  here.

## The two systems

**etcd** is the release archive `etcd-v3.7.5-linux-amd64.tar.gz` (23,996,548 bytes, sha256
`c94423a7...12b4` in `bench/h2h/etcd-v3.7.5.sha256`), tag commit
`fa584c3d18508839a18415675572391aeacd0646`, Apache-2.0. The job downloads it on the runner,
checks size and sha256, and checks that `etcd --version` reports 3.7.5 and the commit. It
never comes to the Mac and no file of etcd's is in this repo.

Every etcd source line this file cites was read at that commit, and that commit is the code
the job runs. The tag `v3.7.5` in `etcd-io/etcd` is an annotated tag (object
`798f159bbf658bf556149e6c34105e59568f369a`) that peels to commit
`fa584c3d18508839a18415675572391aeacd0646` (`git ls-remote` of `refs/tags/v3.7.5^{}`, read
2026-12-31). The job does not rely on the tag staying there: the archive is held by its
sha256, the binary's own `etcd --version` must print a `Git SHA` that begins `fa584c3`
(that check is seven digits wide), and etcd's benchmark tool is built from a checkout
fetched by the full commit id, whose `HEAD` the job compares to all forty digits. A job
where any of these differs stops before it starts a cluster.

Three members on loopback, flags: the cluster's own addresses and names, and one more:

- `--quota-backend-bytes 8589934592`. The default is 2 GiB (`DefaultQuotaBytes`,
  `server/storage/quota.go:30`); 8 GiB is etcd's own suggested maximum (`MaxQuotaBytes`,
  `quota.go:33`). Raised in etcd's favour so that no rung can end in a space alarm.

Defaults that matter at these rates, left as they are (v3.7.5 source lines): snapshot count
10,000 entries (`server/etcdserver/server.go:78`); backend batch interval 100 ms and batch
limit 10,000 operations (`server/storage/backend/backend.go:36-37`); max concurrent streams
`math.MaxUint32` (`server/embed/config.go:68`); max request size 1.5 MiB; heartbeat 100 ms
and election timeout 1,000 ms. None of them caps a rate on the ladder below.

**Ours** is `exchange_server` at the pin, three replicas of one shard, flags:
`--raft-fsync-async --raft-tick-ms 50 --symbols 8` and its addresses. Everything else is a
default (state image every 100,000 applied entries, v2 Raft files, pipelined replication
over TCP). `--raft-tick-ms 50` is not the default (5 ms): the tick gates heartbeats and
elections only, and every replicated latency row of this repo uses it. etcd's equivalents
are its defaults, 100 ms and 1,000 ms.

**Which engine, held by content.** The engine is main's at
`0b6cdeb0ba017f0a6ca61bddb390fd36bef9fe3a`, the main this change was merged with before
this file was pushed, plus this change's own client and build target. This change touches
no engine source. For the server that main is the same as
`cb8a42660e2111d2558819c1dd0b62f9438708cd` (#252): the two changes after it (#255, #257)
touch nothing the server is built from. The pin is the tag `repl-h2h-pin` on the commit
this change lands on main as. So that a scored run cannot drift onto a later main's
engine, what the server and the client are built from is held by git id in
`bench/h2h/repl-h2h-engine.trees`: the folders `src/exchange`, `src/raft`, `src/rkv` and
`src/server`, the client's two files, `proto`, `cmake` and the top `CMakeLists.txt`. The
list is what a build's dependency records name for the two programs (ninja's, on the Mac;
not re-derived on Linux). Folders neither program is built from (`src/itch`, say) are not
held: main changes them often, as #255 did. In every stage the job compares the ids with
the commit it was given before it fetches or builds anything
(`scripts/repl_h2h_engine_check.sh`) and stops with `why=engine_tree` where one differs:
at a scored dispatch that is a void. If main changes one of those paths before this change
lands, the pin's commit fails that check and nothing can be scored on it; the ids and this
paragraph would then need a dated addendum before any scored run.

**A default that changed under this file (#252).** While this file was being finished,
main changed one default of the engine: every book's id map now starts sized for 1,024
orders and doubles as it fills (it was 65,536); the order pool still reserves 65,536. The
job passes no sizing flag, so at the pin ours runs the new default. `--initial-orders
65536` would restore the old sizing and is **not** passed: choosing it now would be tuning
in our favour after the fact. With New-only flow our books go deep (about one resting
order per five writes over 8 symbols), so at the pin the maps double inside rungs, which
the engine of the blind runs did not do; #252's own text reports costs of the new default
for deep books. The probabilities under "Claims" were set on 2026-12-30, before #252, and
are **not revised** for it. The unit stage and the memory check were run again with it;
the two blind runs were not (they run every rung at 2,000/s and steer by a made-up
capacity, so the map's size changes nothing they report). All of it is under "Runs before
this file".

### fsync on both: an answer waits for a majority of disks

- **Ours, `--raft-fsync-async`** (`raft::Config::durable_acks`). The Raft loop writes
  appended entries; a syncer thread `fdatasync`s them. A follower acknowledges only what
  its disk holds. The leader counts itself only up to its own durable index. A write is
  answered after a majority of the three disks hold its entry and the engine has applied
  it. This is the mode of this repo's 48-hour soak.
- **etcd**. Each member `fdatasync`s its write-ahead log before it acknowledges
  (`server/storage/wal/wal.go`, `sync()`); the leader sends to followers in parallel with
  its own save (`server/etcdserver/raft.go`). A Put is answered after the entry is
  committed and applied to the in-memory store. The bbolt backend is committed in batches
  (the 100 ms / 10,000 defaults above), which the answer does not wait for; the log is
  what makes the write durable.

**The durability check, in every job, before anything is timed.** For each system: a fresh
cluster with every member under `strace -f -e trace=fsync,fdatasync`, then 2,000 writes
with exactly one in flight. A write can only be answered after two members have each
completed a sync that began after that write reached them, and the next write is not sent
until the answer, so no sync can serve two writes: 2,000 serial writes need at least
4,000 syncs. The check passes when all 2,000 are acknowledged and both counts, summed
over the three members, are at least 4,000: the system's own counter (ours: `fdatasyncs`
in `Info.raft_stages`; etcd: `etcd_disk_wal_fsync_duration_seconds_count`) and the calls
strace saw. The unit stage also runs the two negative controls, which must fail it with
all 2,000 writes acknowledged: etcd with `--unsafe-no-fsync`, ours without
`--raft-fsync-async`.

## The client and the writes

One client for every arm, `repl_h2h_client` (`src/h2h/repl_client.h`, tests in
`tests/repl_client_test.cpp`):

- **Open loop.** Request i is due at start + i / rate whatever the server does. Response
  time is the answer minus the due time, so a stalled server is charged for every request
  that fell due while it stalled (no coordinated omission; a test stalls a server and
  counts). Two pacing threads sleep to the next due time and send everything due.
- **In-flight cap: one second of offered load**, identical for every arm. A request due
  while that many are unanswered is shed: never sent, counted as offered and not
  acknowledged.
- **One histogram** for every arm (`exchange/histogram.h`: 16 sub-buckets per power of
  two, so an edge is at most 6.25% from the value).
- **The two gRPC arms share every line of the client path**: gRPC C++'s generic stub,
  callback API, one unary call per request with bytes serialized beforehand, 100 channels
  to the leader (the etcd documentation's benchmark setting), requests dealt to them in
  turn, only the call's status read.
- **Arm E, etcd**: `/etcdserverpb.KV/Put`. The request is written by hand (tag 0x0A, key
  length, key, tag 0x12, value length, value), so no etcd file is needed. Key: 16 bytes,
  `k` and i in 15 digits, counting up. Value: 32 bytes from a hash of i. 52 bytes on the
  wire; key + value are 48 bytes.
- **Arm O, ours over gRPC** (the primary arm): `/exchange.v1.Exchange/Submit`. The request
  is 15 to 21 bytes of protobuf (mean 19.1 over the first 10,000). **The smaller request
  is ours.** What Raft replicates is the 48-byte `Message`, the same payload size as
  etcd's key + value.
- **Arm B, ours over binary order entry** (secondary, "a different client protocol"): 8
  connections, 64-byte frames, answers matched by tag. Coarse ladder only.

**The writes on our side are New limit orders only**, generated by the client
(`order_at`, seed 1, frozen): request i goes to connection c = i mod C; h =
splitmix64(splitmix64(seed) xor i); side = h & 1; symbol = (h >> 1) mod 8; price = 9,992 +
((h >> 8) mod 17), so 9,992 to 10,008 on both sides; qty = 1 + ((h >> 16) mod 100); GTC.
Each connection is one client with two accounts, 1 + 2c buying and 2 + 2c selling, so
self-trade prevention never fires, and its ids are (account << 48) | n, rising per
connection (the SDK's convention). A gen-flow file was not usable: with 100 connections a
cancel can reach the shard before its New. As a property of the generator (pinned in
`ReplClientFlow.NothingIsRejectedAndTheMatchingPathIsExercised`): of the first 1,000,000
orders at 100 connections, 439,204 (43.9%) trade on arrival in 795,469 trades, none is
rejected, and 196,219 (19.6%) are resting at the end. The matching path is exercised; the
books grow by about one resting order per five writes.

## One job

One job is six blocks in a mirror, `X Y B | B Y X`: X is arm O on odd dispatches and arm E
on even ones, Y the other, B arm B. The first three blocks are run order 1 ("pair 0"), the
last three run order 2.

**A block** is one arm's ladder. Offered rates 2,000, 4,000, ... 128,000 writes/s
ascending to the first rate that fails, then (arms O and E) four geometric bisections
between the highest passing and that failing rate, which narrows the bracket to a factor
of 1.044. Arm B has no bisection. Every attempt runs on a **fresh cluster** in a fresh
directory: 3 s warm-up, then a 15 s window, then up to 5 s for late answers.

**The timing rule.** An attempt meets it at a bound when no request failed (in warm-up or
window), at least 99% of the window's offered requests were acknowledged, the leader did
not change (same leader, same term on every member, no member saw a leader change), and
the p99 response time over the **offered** requests is within the bound. A request that
was shed or never answered counts as slower than any bucket. Our p99 is read at its
bucket's upper edge, etcd's at the lower edge.

**An attempt passes at a bound** when it meets the timing rule and, **on our side only**,
its per-rung check held and it was not client-limited at that bound (both below). etcd
passes on the timing rule alone. The asymmetry is against this repo.

**The top of the ladder stays at 128,000/s.** A system that passes it has no failing rate.
For ours that only understates us (the floor is 128,000). For etcd it means its capacity
is not bounded, there is no ratio, and the claim is not held in the frozen words below.
The top is not raised: the memory check and the job's time are sized to it, the shared
gRPC client is not expected to offer more than that from one runner it shares with three
servers, and raising it could only help this repo.

**The bounds.** Primary: **300 ms**. Secondary, read from the same rungs: 100 ms and 20 ms.
The choice was made before any data and comes from etcd's own source, v3.7.5:

- `DefaultWarningUnaryRequestDuration = 300 * time.Millisecond`
  (`server/embed/config.go:66`), the default of `--warning-unary-request-duration`
  (`server/etcdmain/help.go:264`; the help says a warning is logged when a unary request
  takes longer). It times the whole unary RPC on the server
  (`server/etcdserver/api/v3rpc/interceptor.go:81-97`). This is the request-level figure
  etcd itself calls slow, so it is the primary.
- `DefaultWarningApplyDuration = 100 * time.Millisecond` (`server/embed/config.go:65`), the
  default of `--warning-apply-duration` (`help.go:290`). It times one request's apply step
  only (`server/etcdserver/apply/uber_applier.go`), not the request, so it is not the
  primary; 100 ms is kept as a secondary bound.
- 20 ms is this repo's own habit for replicated latency rows, kept as the tight secondary.

Why the choice cannot favour us: it was made before any measurement, and of the three the
loosest bound is the primary, which helps whichever system has the longer tail. My
expectation, not a fact: that is etcd at these loads. The ladder is steered by the
primary bound only, so at 100 ms and 20 ms the brackets are wider (often a whole coarse
step).

**Attempts.** A rate gets a second attempt, on another fresh cluster, when its first
fails at the tightest bound (20 ms). So at every bound a rate fails only when two
attempts in a row fail at it. The scorer prints how many rates passed only on their second
attempt, per system; if one side's scored rate needed its second attempt and the other
side's never did, the row says so.

**Per-rung check**, after each attempt once the members agree on what is committed. Ours:
every replica applied the same count, between the acknowledged and the sent requests; zero
Rejected events in the leader's event log; the three replicas' input and event logs
byte-identical. etcd: every member holds the same key count, between acknowledged and
sent; the members' KV hashes are equal.

What a failed check means is not the same on the two sides, and the difference is against
this repo:

- **On our side it is a result, not a void.** The attempt fails for ours (so the rate needs
  its second attempt, and the ladder goes below a rate that fails twice). If the attempt
  met the timing rule at any bound, that is a defect of this repo under this load: the job
  is scored, there is no replacement job, every claim on that arm reads "not held: ours
  failed a correctness check at R/s (which check)", and the finding goes in the README
  whatever the ratios are. A check that fails on an attempt that also failed every bound
  on timing (an overloaded cluster that did not converge in time) is listed by the scorer
  and is not a finding.
- **On etcd's side it voids the job**, printed in words. A wrong key count or hash there
  more likely means this harness is wrong than etcd, and no credit is taken from either.

**Client-limited rates.** The client records its own lateness: for every request it sent
in the window, the hand-over to the transport minus the request's due time. An attempt is
**client-limited at a bound** when the p99 of that send lag, read at its bucket's upper
edge, is over a tenth of the bound (30 ms, 10 ms, 2 ms). A rate is client-limited when
any of its attempts is. Why a tenth at p99: the response time is measured from the due
time, so it contains the send lag; with the lag's p99 within a tenth of the bound, the
client alone cannot move a p99 verdict by more than a tenth of the bound, which is the
order of the instrument (a bucket is 6.25% wide, a bisected bracket 4.4%). The quantile
and the tenth were fixed on 2026-12-30, before any run of this job on a runner. The blind
runs report, per timed rung, three booleans: client-limited at 300, 100 and 20 ms, taken
at the blind rate of 2,000/s. They describe the instrument, not either system. The numbers
are not changed after seeing them: if the client is limited at 20 ms even at 2,000/s, that
is reported under "Runs before this file" and the 20 ms claim stands as written. The
rule, each part against this repo:

- a client-limited attempt never passes for ours;
- a client-limited failing rate never bounds etcd, **unless** ours passed a rate at least
  as high at that bound through the same gRPC client in the same job (the client was then
  shown to drive that rate, so the failure is etcd's). Otherwise etcd's upper bound moves
  up to the next failing rate that is not client-limited. If there is none, etcd is not
  bounded and there is no ratio;
- a client-limited attempt that meets the timing rule still passes for etcd;
- arm B's passes prove nothing about the gRPC client and are not used for the exception;
- the scorer prints the client-limited rates per system and bound for every job.

What the rule does not see: a client that sends on time and reads answers late. Both gRPC
arms share every line of that path, so it weighs on both; arm B's reader is different
code, which is one reason arm B is secondary.

**etcd's own tool**, once per run order, after etcd's block: `tools/benchmark` built on the
runner from the tag's commit, `put` with 100 connections and 1,000 clients (the etcd
documentation's setting), 200,000 puts of 16-byte keys with 32-byte values, against the
leader of a fresh cluster. The tool's whole run is those 200,000 puts (`--total 200000`);
it is not a rung of the ladder and no rate is offered to it.

Its keys, from the source at the tag's commit (`tools/benchmark/cmd/put.go`):
`--key-space-size` is "Maximum possible keys" and defaults to 1 (line 67); with
`--sequential-keys` (line 68) put i writes the key `i % keySpaceSize` (lines 108 to 110),
otherwise a random key below `keySpaceSize` (line 112). So the documentation's command, which sets no key space, writes
one key over and over. The job passes `--sequential-keys --key-space-size 200000`: with a
key space equal to the total, i runs from 0 to 199,999 and every put of the run writes a
new key, as every request of arm E does (arm E's key is the request's own number, so it
never repeats in a rung of any length). The job does not take this on trust: after the
tool it checks that all three members hold exactly 200,000 keys and equal hashes, and a
run where they do not is void.

The tool's requests per second carry **no p99 bound**, and its clock starts after its rate
limiter's wait (lines 97 to 99), so as an estimate of etcd's capacity under a p99 bound it
can only be too high.

**Sustain.** After the six blocks, each gRPC arm runs once more at its highest passing
rate of the job, with a 60 s window, under the same pass and attempt rules. Secondary and
not part of any claim; if either side fails it at a claim's bound, the README says so
beside that ratio.

## The figures

Per run order, per bound, per arm, from every rate the block visited:

- **Ours: the floor.** The highest rate that passes with every lower visited rate passing
  too, credited what the client measured as acknowledged there (the lower of two passing
  attempts). A lower bound on our capacity.
- **etcd: the ceiling.** The lowest visited rate above etcd's highest passing rate whose
  failure counts under the client rule, credited at its offered rate. An upper bound. If
  etcd passes nothing, that is the lowest such rate it was offered.
- **Ratio** = ours / max(etcd's ceiling, etcd's own tool's requests per second in that
  run order). etcd is credited the larger. If ours passed nothing the ratio is 0.
- **No ratio** when etcd has no ceiling: it passed the highest rate offered (128,000/s),
  or every rate it failed was client-limited. Its capacity is then not bounded, no number
  is printed as a ratio (not a 0, which etcd did not earn us), and the run order counts
  against the claim.

Rounding, against this repo: our rates round down, etcd's up, ratios down (2 decimals),
our latencies up and etcd's down (0.1 ms). Claims are judged on the unrounded values. No
figure is finer than its instrument: a p99 is a bucket edge, a capacity is a bracket.

## Claims

Threshold 1.5 in every claim. A claim **holds** when the scored jobs cover 3 CPU models
and every run order of every scored job (two per job) has a ratio of at least 1.5. It is
**not held** when, in any scored job, a run order's ratio is under 1.5, a run order has no
ratio (etcd not bounded), or the claim's arm failed a correctness check on an attempt that
met the timing rule. Otherwise it is **not decided on 3 models**.

| claim | arm | p99 bound | P(holds) | my band for the ratio (80%) |
| --- | --- | --- | --- | --- |
| **C1 (primary)** | O, same gRPC client | 300 ms | 0.42 | 1.2 to 4.0, median 2.2 |
| S100 | O | 100 ms | 0.32 | 0.9 to 4.0, median 2.0 |
| S20 | O | 20 ms | 0.10 | 0 to 2.5, median 0.8 |
| C2 | B, a different client protocol | 300 ms | 0.65 | 1.5 to 8.0, median 3.5 |

What the bands rest on (no measurement of either system under this job): etcd's
documentation reports 44,341 writes/s to the leader on three 8-vCPU machines with 100
connections and 1,000 clients; here all three members and the client share 4 vCPUs. This
repo's replicated rows were taken without fsync and never through 100 unary gRPC
connections. The fsync-on path has not been loaded before these runs. My guesses: etcd's
ceiling 8,000 to 30,000/s (median 16,000) and its tool 10,000 to 35,000/s (median 20,000);
ours over gRPC 15,000 to 70,000/s (median 40,000); ours over binary a floor of 64,000 or
128,000 (probability 0.8 together). The tool's figure is the likelier denominator, which
is why C1 is below even odds. S20 is low because the tool's figure has no p99 bound at
all while our numerator must hold 20 ms with the client's lag p99 within 2 ms on a
saturated runner. Sustain: P(ours holds 60 s at 300 ms in every scored job) 0.6; the same
for etcd 0.6.

The ways to miss that are not a ratio, each already inside the probabilities above:
P(ours fails a correctness check on an attempt that met the timing rule, in any scored
job) 0.05; P(etcd passes 128,000/s in any run order) 0.01; P(some run order leaves etcd
unbounded at 300 ms because every rate it failed was client-limited) 0.05; P(the client
is limited at 20 ms at some rate ours would otherwise pass, in most run orders) 0.5.

Probability that the series ends "not decided on 3 models" for C1: 0.10 (hosted runners
have shown two or three CPU models; a miss on any model decides it the other way).

## Void rules (any one voids the dispatch; it still counts against the 8)

- the job did not finish, its command exited non-zero, or it left no result file;
- not the pinned etcd (version, commit, sha256, what `etcd --version` reported) or not
  the frozen flags on either side;
- the runner did not report exactly one CPU model, or not 4 CPUs;
- the durability check did not run or failed on either side (a fixed 2,000 serial writes
  before anything is timed: the rig's precondition, the same for both);
- etcd's own tool did not run in each run order, as planned, with a figure and its own
  key-count check;
- procedure: block order, a missing block, an attempt that could not be run or was not
  run as planned (rate, window, connections, pacing threads, seed, cap), counts or a
  histogram that do not add up, an attempt without its check, the second-attempt rule not
  followed, rates that are not the ladder the rule produces from the attempts' own
  verdicts, a ladder that stopped early, the sustain rung missing or at the wrong rate;
- a per-rung check failed **on etcd's side** on an attempt that met the timing rule at any
  bound ("check failed on etcd: ...").

Not a void: a per-rung check that fails on our side. That job is scored and the claim is
not held (see "Per-rung check").

A file from another commit, another dispatch number, or a blind stage is refused, not
voided.

## Stopping rule

Dispatches at the pin, one at a time, `--dispatch 1`, `2`, ... The series ends at the
first dispatch after which the scored jobs cover 3 distinct CPU models, or at **8
dispatches**, whichever is first. Every dispatch that is not void is scored, whichever
way it falls. No dispatch after the end is taken. At the cap without 3 models and without
a ratio under 1.5, the outcome is "not decided on 3 models" and the README prints the
ratios where the job ran.

After the pin there are no code changes. If our fsync-on path cannot hold the lowest rate,
that is the result and it is printed.

## Frozen README wording

The scorer writes the sentence (`sentence()` in `scripts/repl_h2h_score.py`; a test pins
it). A README row leads with C1 and prints the 100 ms and 20 ms figures beside it
whichever way they fall. Every sentence that states a ratio names its bound.

- Held: "Held: this repo's replicated order entry (New limit orders, through the same
  gRPC client as etcd) against etcd v3.7.5 on a single 4-vCPU runner, one shared virtual
  disk, loopback (fsync on both: an answer waits for a majority of disks), highest
  acknowledged writes per second with p99 under 300 ms: at least Nx etcd's in every run
  order (Lx to Hx etcd's, R run orders of J jobs on M CPU models). Limits: one 4-vCPU
  runner, shared disk, loopback, C++ against Go, different state machines."
- Not held: the same opening, then every reason that applies, joined by "; ", then "(Lx to
  Hx etcd's [in the N run orders with a ratio], R run orders of J jobs on M CPU models)"
  or "(no run order has a ratio, ...)". A loss reads as a loss. The reasons, in this order:
  - "ours failed a correctness check at R/s offered (which check; dispatch D)[ and N more],
    in K of J scored jobs"
  - "under 1.5x etcd's in K of R run orders"
  - "etcd passed the highest rate offered (128,000/s) in K of R run orders, so its capacity
    is not bounded; ours acknowledged X/s"
  - "both passed the highest rate offered (128,000/s) in K of R run orders: the ladder ran
    out, etcd's capacity is not bounded; ours acknowledged X/s"
  - "every rate etcd failed was client-limited in K of R run orders, so its capacity is not
    bounded; ours acknowledged X/s"
- Not decided: "Not decided on 3 models: ... Lx to Hx etcd's over R run orders of J jobs
  on M CPU models, D dispatches, V void."
- Arm B's sentence says "through its binary order entry, a different client protocol from
  etcd's gRPC" in place of "through the same gRPC client as etcd".
- "Beside it:" follows the outcome when any of these is true: one side's scored rate
  passed only on its second attempt and the other's never; etcd is credited its own
  tool's figure; either side had client-limited rates at that bound; etcd's upper bound
  was moved past client-limited rates; either side failed its sustain rung at that bound;
  ours failed a correctness check through its other client path.

The README section keeps the "what it does not show" list above.

## Runs before this file

Every run on a runner before this file was pushed, in order, with what each showed. Run
numbers are runs of `Savi-Swar/offload`; commits are commits of this change's branch.

**Runs of the repository's CI-equivalent (2026-12-31). None of them starts etcd or the
job script.**

1. Run 52922327559 at `01933b8b2ff779d55c1a488535340ffdfb740215`: rc 1 after 5 s. My command
   left out the runner's package install, so the configure step found no Protobuf. Nothing
   was built. Not a result about the code.
2. Run 52922656566 at the same commit, with the usual command: rc 1 after 97 s. The
   runner's GCC refused an `if` without braces around a gtest macro at
   `tests/repl_client_test.cpp:43` (`-Werror=dangling-else`; the Mac's compiler does not
   warn). The build stopped there. Fixed by braces alone in
   `9a4592bdd17e00acf652464054c50e4e2e1dc2a2`; the three new C++ files hold no other case.
3. Run 52923111828 at `9a4592bdd17e00acf652464054c50e4e2e1dc2a2`: **rc 0** after 2,135 s,
   no process left behind. Release build and 722 of 722 tests; the tools suite 4,112 passed
   and 14 skipped; the SDK suite 234 passed; the smokes; the sanitizer build and 692 of 692
   tests; the thread sanitizer stage.

**A change made before the job's first run, after reading how the log is published.** The
driver printed one `RUNG_JSON` line per record as it was made. The job's log is public and
stamps every line with the time it arrived, so the time between two lines would have shown
how long a step took: etcd's own tool's 200,000 puts, or the 2,000 serial writes of the
durability check. No figure was printed, but one could have been worked out, and a blind
stage is meant to let nothing out that moves with either system's speed. From
`074ea4e3f030390283a178a6ffbf9f0d72bc9c72` on, the unit, memory and blind stages print
their record lines together when the stage ends (the uploaded file is still rewritten
after every record, and the scored stage prints each record as it is made). What such a
stage's log still shows is the job's total length, most of which is package installs,
builds and windows of fixed length. This was found and changed before any run of the job,
so no log from before it exists. The commit changes the driver and its test only; the
CI-equivalent's rc 0 above is at its parent `9a4592b`. The head this file is pushed at
gets a CI-equivalent of its own before the pull request opens; a file cannot name a run of
its own commit, so that run's number is in the pull request.

**Unit stage, first run (2026-12-31): run 52929621695 at
`074ea4e3f030390283a178a6ffbf9f0d72bc9c72`, rc 1 after 282 s, no process left behind.**
One fault, in the harness: after three steps it asked etcdctl for a member's key count as
JSON, and etcdctl 3.7 gives a count only with `--write-out=fields` (it exits 128
otherwise: `etcdctl/ctlv3/command/get_command.go` lines 106 to 109 at the tag's commit).
So the key counts and hashes of etcd's members after the wire check, after etcd's short
rung and after etcd's own tool were not read. The driver now asks for the fields output
and reads its `"Count" : N` line (`printer_fields.go` line 77).

What the run did show, all of it fixed counts and booleans:

- the archive's size and sha256 matched, the binary printed version 3.7.5 and Git SHA
  `fa584c3`, and the benchmark tool was built from the full commit;
- the client's 12 unit tests passed under the runner's compiler;
- the durability check held for both: 2,000 writes acknowledged one at a time; ours
  counted 2,000 syncs on each of the three replicas and strace saw 2,000 on each; etcd
  counted 2,000 on each member and strace saw 2,098 on each;
- both negative controls failed the check as they must: 2,000 writes acknowledged, 0 syncs
  counted and 0 seen, on every member;
- the hand-written put: 5,000 keys read back from a member the client never spoke to,
  every value equal;
- the short rungs at 2,000/s of ours over gRPC and over the binary protocol: every request
  acknowledged, the check held, the client not limited at any bound.

**What that run's public log exposed that it should not have.** When a unit step fails the
job prints the last 12 lines of each server's log for that step, and etcd writes the time
on every line. 72 such lines were printed, from two steps: the end of the wire check
(step 5) and the end of etcd's short rung (step 7). All are shutdown and election
messages; none is from the tool's step (step 9, whose logs the job does not keep), none
is from the start of a step, and none states a rate or a latency. Worked out from the
order of the steps, without the times themselves:

- between the two stamped moments lie ours' short rung and etcd's, both at 2,000/s with
  fixed windows: nothing there moves with either system's capacity;
- the tool's 200,000 puts have no stamped line before or after them from etcd. But the
  platform's own log stamps the lines the driver printed when the stage ended, straight
  after the tool's step. That end, less the stamped end of step 7, is the length of step 8
  (ours' short rung over the binary protocol, about 13 s of fixed windows plus a cluster's
  start and stop) plus the whole of step 9 (a cluster's start, the 200,000 puts, the
  failed count, the stop). So the public log holds an **upper bound on how long etcd's own
  tool took, which is a lower bound on its requests per second**, loose by at least the
  length of step 8 and two cluster starts;
- in the same way the driver's start (stamped by the platform) and the stamped end of
  step 5 bound the first five steps together, the 2,000 serial writes of etcd's two
  durability runs among them: looser still.

I have not read the platform's stamps and will not before the results are in. The times
in etcd's lines I saw when I read the log's tail; I have not subtracted any of them from
anything. From the commit after `074ea4e` on, the job cuts the time from every server-log
line it prints.

**Where the four probabilities were recorded before that run, and how they got there.**
The unit stage's first run was dispatched on 2026-12-31 at 08:13Z. The figures in the
claims table (C1 0.42, S100 0.32, S20 0.10, C2 0.65) have not been changed since
2026-12-30. The records, none of them public, so a reader has my word and these for it:

- a local commit of this file as a draft, `633bce41324aeae174f21ca852c4351106b445e8`,
  committer date 2026-12-30T17:01:23Z, never pushed: the table's four rows are its lines
  283 to 286 and are the same, character for character, as the rows in this file. It is
  kept in the lane's worktree under the local ref `refs/laneK/prediction-draft-2026-12-30`
  until the outcome is merged, and the coordinator read it there on 2026-12-31. A
  commit's date is whatever the machine's clock said, and nothing outside the machine
  vouches for it;
- the session's own log shows the edit that wrote those four figures at
  2026-12-30T15:58Z.

They are not the first estimates. The design report to the coordinator (2026-12-30,
14:44Z; the lane's notes hold the same line) said: the 1.5 claim on the same gRPC client
holds about 0.40, the binary arm's about 0.80. Two steps lie between, both on 2026-12-30
and both before any run on a runner:

1. The first draft of this file (15:36Z) had C1 0.45, S100 0.35, S20 0.15, C2 0.70. I did
   not write down a reason for each figure's move from the design report. What had changed
   between the two is the claim itself: the design report's primary bound was 100 ms and
   it had no secondary bounds, and its estimates were made before the bands for etcd's
   ceiling, etcd's tool and both of our arms were written out ("What the bands rest on",
   above). My reading today, which is not a record from then: with the bands written, a
   floor for the binary arm of 64,000 or 128,000/s at a probability of 0.8, and the tool's
   figure as the likelier denominator, do not support 0.80 for C2 on every run order of
   three CPU models.
2. The edit at 15:58Z took all four down (0.45 to 0.42, 0.35 to 0.32, 0.15 to 0.10, 0.70 to
   0.65) together with the coordinator's rulings of that afternoon, which added ways to
   miss that are not a ratio: a correctness finding on our side, etcd left without a
   ceiling, a client-limited rate that cannot count as a pass for ours. The same edit
   added the paragraph that lists their probabilities.

No figure in the claims table, the bands or the lists of probabilities has been changed
on or after 2026-12-31.

**Unit stage, second run (2026-12-31): run 52932317878 at
`3df3bd30fe13de6baee3a7168b52617fb42a29c5`, rc 0 after 212 s, no process left behind, no
time of any server-log line in the log.** All nine steps held:

- the pin again: size, sha256, version 3.7.5, Git SHA `fa584c3`, the tool built from the
  full commit; the client's 12 unit tests;
- the durability check: ours 2,000 acknowledged, 2,000 syncs counted and 2,000 seen by
  strace on each replica; etcd 2,000 acknowledged, 2,000 counted on each member, and
  2,066, 2,068 and 2,068 seen by strace (2,098 on each in the first run: etcd syncs a
  little more than once per write, and not the same number every time);
- both negative controls failed it: 2,000 acknowledged, 0 syncs counted and 0 seen;
- the hand-written put: 5,000 keys on each of the three members, every value equal;
- a short rung at 2,000/s for each of the three arms: every request acknowledged, the
  leader unchanged, the per-rung check held (for etcd: the members' key counts and equal
  hashes, read for the first time), the client not limited at any bound;
- etcd's own tool ran its 200,000 puts and left 200,000 keys on each member with equal
  hashes. Its figure stayed on the runner.

**Memory check (2026-12-31): run 52932919835 at
`3df3bd30fe13de6baee3a7168b52617fb42a29c5`, rc 0 after 1,278 s, no process left behind.**
Our side only, through the binary protocol: 8,064,000 writes (what the longest rung can
offer at the top rate: 128,000/s for 3 s of warm-up and a 60 s window), 1,000 in flight,
in a phase of 1,200 s however fast they went. Four booleans, all true: the client
finished, every write was acknowledged, the three replicas were alive at the end, and the
runner's available memory stayed at or above 20% of its total. etcd is not run in this
stage. The check says the longest rung at the top rate fits in the runner's memory on our
side; it says nothing about a rate.

**Blind run 1 (2026-12-31): run 52935929643 at
`3df3bd30fe13de6baee3a7168b52617fb42a29c5`, `--dispatch 1`, rc 0 after 1,498 s, no process
left behind, no time of any server-log line in the log.** The scored job's whole path,
with every timed rung at 2,000/s and each ladder steered by a made-up capacity (9,000,
5,000 and 20,000/s for O, E and B), so that no rate a ladder names says anything about
either system. Its public record holds what was asked for, fixed counts and booleans: 68
records (2 durability checks, 6 blocks, 56 ladder attempts, 2 tool runs, 2 sustain rungs).

- The durability check held for both (ours 2,000 syncs counted and seen on each replica;
  etcd 2,000 counted on each member, 2,078, 2,080 and 2,080 seen by strace).
- The blocks ran in the order O E B, B E O, and each ladder named the rates the rules
  give for its made-up capacity: coarse steps, a second attempt at each scripted fail,
  four bisections for O and E, coarse only for B.
- In all 58 timed records (56 ladder attempts, 2 sustain rungs): every request
  acknowledged, no error, the leader unchanged, the members alive, every member's sync
  counter moved, the per-rung check held.
- **The three client-limited booleans, as committed above:** false at 300 ms, at 100 ms
  and at 20 ms in all 58 timed records (25 of O, 21 of E, 12 of B). At 2,000/s the client
  sent on time by the rule's own measure, the 20 ms bound's 2 ms included. This says the
  instrument is not the limit at the lowest rate; it says nothing about higher rates.
- etcd's own tool ran after etcd's block in both halves and left 200,000 keys on each
  member with equal hashes both times. Its figures stayed on the runner.

**Blind run 2 (2026-12-31): run 52939717148 at the same commit, `--dispatch 2`, rc 0 after
1,477 s, no process left behind, no time of any server-log line in the log.** The mirrored
order, E O B, B O E, on a second CPU model (run 1: `INTEL(R) XEON(R) PLATINUM 8573C`; run
2: `Intel(R) Xeon(R) 6973P-C`; 4 CPUs both times). The same 68 records and the same named
rates as run 1. In all 58 timed records: every request acknowledged, no error, the leader
unchanged, the members alive, every sync counter moved, the per-rung check held, and the
three client-limited booleans false. Both tool runs left 200,000 keys on each member with
equal hashes.

One observation from its durability check, inside the rule and with no cause established:
for etcd's 2,000 serial writes the members' own sync counters moved 2,000, 1,999 and
2,000 (strace saw 2,074, 2,073 and 2,076). The rule needs the sum to reach 4,000 and it
is 5,999. In the three earlier runs of this check every etcd member's counter moved
exactly 2,000. Why one member counted one fewer was not looked into; nothing here tests a
reading of it.

**After main moved (#252): the merged head, 2026-12-31.** Main went to
`cb8a42660e2111d2558819c1dd0b62f9438708cd` while this file was being finished (see "A
default that changed under this file"). The branch was merged with it, the engine check
was added (`bench/h2h/repl-h2h-engine.trees`, at that head 5 paths: all of `src`, `proto`,
`sdk/cpp`, `cmake`, `CMakeLists.txt`), and two stages were run again at that head,
`54eaed3863c8c13247ac5c0db7d3c798ff1b84ed`, with the new id-map default:

- **Unit stage, third run: run 52978614316, rc 0 after 290 s, no process left behind.**
  The engine check passed (5 paths). All nine steps held as in the second run: the pin;
  the client's 12 unit tests; the durability check (ours 2,000 syncs counted and seen on
  each replica; etcd 2,000 counted on each member and 2,098 seen on each); both negative
  controls with 0 syncs; 5,000 keys on each member with equal values; the three short
  rungs with every request acknowledged, the check held and the client not limited; the
  tool's 200,000 keys on each member with equal hashes.
- **Memory check, second run: run 52979526417, rc 0 after 1,259 s, no process left
  behind.** The same 8,064,000 writes through the binary protocol, the same four booleans,
  all true: finished, every write acknowledged, three replicas alive, available memory at
  or above 20% of the runner's total.

The blind runs were not repeated at this head, for the reason given above. A push of that
head before these two runs failed on the Mac's side (the connection dropped while the
machine slept) and reached nothing; it was pushed again unchanged.

**After main moved again (#255, #257), 2026-12-31.** Main went on to
`0b6cdeb0ba017f0a6ca61bddb390fd36bef9fe3a`. #255 changes `src/itch`, which neither program
is built from, and the first form of the engine check, one id for all of `src`, would
have refused the job for it. The list was narrowed to what the two programs are built
from (see "Which engine"); the nine ids it holds are the same at the new merge as at
`54eaed3`, so the memory check above is of the same server and client and was not run
again. One run at the new head, `0c2e10090e79b22314284be292084338b61c5505`:

- **Unit stage, fourth run: run 52984270404, rc 0 after 295 s, no process left behind.**
  The engine check passed (9 paths). All nine steps held: the pin; the client's 12 unit
  tests; the durability check for both; both negative controls with 0 syncs; 5,000 keys on
  each member with equal values; the three short rungs with every request acknowledged,
  the check held and the client not limited; the tool's 200,000 keys on each member with
  equal hashes.

One observation from that run's durability check, inside the rule and with no cause
established, this time on our side: for our 2,000 serial writes the three replicas' own
sync counters moved 2,000, 2,000 and 1,999, and strace saw the same 2,000, 2,000 and
1,999. The rule needs the sum to reach 4,000 and it is 5,999. In the five earlier runs of
this check every replica of ours counted exactly 2,000. etcd in this run: 2,000 counted
on each member; 2,100, 2,098 and 2,100 seen by strace. Why one replica synced one time
fewer was not looked into, as with etcd's member in blind run 2; nothing here tests a
reading of either.

**In sum.** Before this file was pushed: the three runs of the CI-equivalent listed
above, four unit runs, two memory checks and two blind runs. No scored dispatch. No rate,
latency or tool figure of either system was printed or uploaded; the one exposure is the
bound described under the unit stage's first run. Nothing in the pass rules, the scorer,
the constants or the probabilities was changed after any of these runs. The changes made
since the first of them are the braces, the two changes to what the log shows, the way
the harness reads etcd's key count, the two merges with main, and the engine check, which
adds one way for a job to stop before it starts and changes no figure.

## The commands (offload `-L`, at the pin)

    ~/Projects/bin/offload -L -t 150 Savi-Swar/exchange-engine <pin> 'bash scripts/repl_h2h_job.sh --stage scored --dispatch N'
    python3 scripts/repl_h2h_score.py build bench/results/repl-h2h-etcd-<date>.json <pin> DIR1 [DIR2 ...]
    python3 scripts/repl_h2h_score.py check bench/results/repl-h2h-etcd-<date>.json

One dispatch in flight at a time. The job writes its raw record after every rung, sustain
attempt and tool run, and prints each as a `RUNG_JSON` line, so a killed runner loses at
most the rung it was in. A scored job takes about 60 minutes (my estimate, pessimistic
75); `-t 150` is twice that.

## Results

(none yet)

## Addendum 1, 2026-12-31 16:19 UTC: before the pin, before any scored dispatch

Written after the verifier's first read of this file, the rules and the scorer at
`3810321d31359c4aa8031a01b53be1dc4b0e1c71`. Nothing above this line is changed. No scored
dispatch has been made, no rate or latency of either system has been seen, and the four
probabilities stand as written. The rules file (`scripts/repl_h2h_rules.py`), the driver,
the job script and the nine held engine paths are unchanged. The scorer changes in two
places, items 1 and 2, each against this repo; the rest are corrections to this text and
tests.

1. **A new void rule: an etcd member that dies during a rung.** As pushed, an attempt on
   etcd's side during which one of its three members died failed the timing rule (the
   driver records the leader as not stable when a member is gone), so it counted as etcd
   failing that attempt, and twice at one rate as etcd failing that rate. That would lower
   etcd's upper bound, in this repo's favour, on a failure this job cannot tell from a
   fault of its own. Now: a timed attempt on etcd's side, in a ladder or the sustain rung,
   whose record says a member was not alive when the client finished, voids the dispatch,
   whatever its timing was and whether or not the rate's other attempt passed. The reason
   printed is "an etcd member died during a rung". It counts against the 8 like every
   void. If that happens in every dispatch the series ends with nothing scored and says
   so; it does not end with a ratio.

   What does not change: **a leader change with every member alive is a failed attempt, on
   etcd's side as on ours** (the timing rule above), and the job is scored. **A member of
   ours that dies is not a void**: the attempt fails for ours, its check reads "a member
   died", the scorer lists it, and the job is scored with no replacement.

   The driver already recorded `members_alive` on every rung before the first run of the
   job; it is not changed. An attempt whose record lacks that field is now "an attempt
   without its check" (a procedure void), as one without its check or its leader field
   already was.

2. **The sustain note stands beside C2 as well.** The text says of the sustain rungs "if
   either side fails it at a claim's bound, the README says so beside that ratio". As
   pushed, the scorer wrote that note beside the three claims on arm O only. It now writes
   it beside C2 too, at C2's bound (300 ms): etcd's in the same words, and ours as "ours
   through the gRPC client did not hold its highest passing rate for 60 s in K of J
   jobs", because the sustain rungs are the two gRPC systems' and arm B has none of its
   own. The sustain rung is still not part of any claim; no outcome moves.

3. **Correction: when the first unit run started.** "Runs before this file" says the unit
   stage's first run "was dispatched on 2026-12-31 at 08:13Z". The run (52929621695) was
   created at 2026-12-31T08:14:45Z; 08:13Z was from my notes. Both are after the draft's
   committer date, 2026-12-30T17:01:23Z.

4. **Correction: where a request's bytes are made.** "The client and the writes" says the
   gRPC arms make "one unary call per request with bytes serialized beforehand". Before
   the call, yes; not before the pacing. Each request's bytes are built inside the
   transport's `send()`: `request_bytes()` at `src/h2h/repl_client_main.cpp` line 225 for
   both gRPC arms (etcd's hand-written 52 bytes, ours a protobuf serialization), and the
   binary arm's frame at line 331. That is after the pacer has stamped the send lag
   (`src/h2h/repl_client.h` lines 212 and 213) and before the call starts (line 230). So
   on every arm the cost of building the request is outside the send lag, which the
   client-limited rule reads, and inside the response time, which runs from the due time
   to the answer. The two gRPC arms build different bytes, and which costs more was not
   measured. No code changes for this.

5. **What "not converged" counts as.** After a rung the driver waits up to 30 s for the
   three members to agree on what is committed; if they do not, the per-rung check's
   result is "not converged". The text above mentions it only for an overloaded cluster.
   It is a failed check like any other. On our side: the attempt fails; if it met the
   timing rule at any bound it is a finding, the job is scored, and every claim on that
   arm reads "not held: ours failed a correctness check at R/s offered (not converged;
   dispatch D)"; if it also failed every bound on timing it is listed and is not a
   finding. On etcd's side: on an attempt that met the timing rule at any bound it voids
   the dispatch ("check failed on etcd: not converged"); on one that failed every bound
   it is recorded and the job is scored.

6. **Tests added, changing no rule.** The verifier's mutants of the rules and the scorer
   left some alive. Tests now pin: ours credited what it acknowledged at its floor, the
   lower of two attempts, where that is under the offered rate; our printed rates rounding
   down and etcd's up on fractional values, in the sentence and the text; a ratio of
   exactly 1.5 held and one request under it not; the client proven by the higher of our
   two blocks; a request shed in the warm-up counted as never sent; a rate that was
   client-limited in one run order only still listed; one sustain record with no rate for
   a system that passed nothing; a window's offered count equal to rate times window; two
   result files in one folder read as no result file; and the literals 1,000 (the tool's
   clients), 8,064,000 (the memory check's writes) and 20% (the memory floor). In the
   client's tests: a response time exact to its bucket at 19, 20 and 25 ms, a pacer 25 ms
   late charged in both histograms, and order ids counting from 1 on each connection.

## Addendum 2, 2026-12-31 17:47 UTC: one held id changed on main; before the pin, before any scored dispatch

Nothing above this line is changed. No scored dispatch has been made, and no rate or
latency of either system has been seen.

**What happened.** "Which engine, held by content" says that if main changes one of the
nine held paths before this change lands, the pin's commit fails the engine check and the
ids need a dated addendum before any scored run. Main did: #261, merged as
`d5765b5bf65e7cae4500619f297e1e87ccd81dcb`, adds one line to the top `CMakeLists.txt`
(line 29):

    add_subdirectory(src/itch_h2h)

So that file's id went from `c2eef71df092418ed7f02a80295fe2b59157e6d6` to
`788d744ebd6d4c20e1467175626ded992a8a81d0`. The other eight ids are as they were, on that main
and here. The check did what it is for: at the merge of this branch with that main, before
the manifest was touched, `scripts/repl_h2h_engine_check.sh` refused the commit and named
the file and both ids, so a job at the pin would have stopped with `why=engine_tree`
before fetching or building anything.

**What changed here.** This branch is merged with main `d5765b5` (#258, #259, #260, #263
and #261 since the main named above; only #261 touches a held path). The manifest's line
for `CMakeLists.txt` now holds the new id, and its comment names the new main. The server's
sources, the client's two files, `proto` and `cmake` are untouched: the engine is the one
this file was written about, built by a top-level file with one more line.

**What that line adds, and how it was checked.** `src/itch_h2h/CMakeLists.txt` declares
two cache variables and three functions for another head-to-head. It adds targets of its
own only when `EXCHANGE_ITCH_H2H_CPPTRADER_DIR` is set, which this job never passes (the
job configures with `-DEXCHANGE_BUILD_GRPC=ON`, plus the tests in the unit stage, and
builds `exchange_server` and `repl_h2h_client` only). The functions are otherwise used by
`tests/CMakeLists.txt` for test programs of that other head-to-head.

Not taken on trust: read from a build's own records, on the Mac with ninja, in one build
directory, before the merge (at `9bc8f323e69882045b188ed0ad503670595ea746`) and after it
(build files regenerated from the merged tree):

- what `exchange_server` and `repl_h2h_client` are built from (`ninja -t inputs`, then
  `ninja -t deps` for each object): 133 inputs, 9 objects, 64 files of this repository,
  the same lists byte for byte before and after, and the same 64 files the manifest was
  first derived from;
- the commands that compile and link them (`ninja -t commands`): 16, byte for byte the
  same, so no flag of either program moved;
- after the build files were regenerated, ninja had no work to do for either program.

The limit stated above still holds: these records are macOS's, not re-derived on Linux.
The runner does not repeat the comparison; the job there builds the two programs by name
and nothing else.

**What stands.** The claims, the four probabilities (C1 0.42, S100 0.32, S20 0.10, C2
0.65, set on 2026-12-30 and not revised), the rules, the scorer as Addendum 1 left it, the
driver and the job script. Not rerun: the memory check, since the server's sources are
the ones it ran on. Run again at the new head, before the pin: the unit stage and the
repository's CI-equivalent from a clean build directory. Neither can be named here by
number, since this file is part of the commit they run on; both are in the pull request.

## Result addendum 2027-01-01 00:36 UTC: six scored dispatches; the primary claim and both tighter bounds missed, neither side held its rate for 60 s, the claim through a different client protocol from etcd's gRPC held

Appended by script after `date -u`; every figure is read from the scorer's record `bench/results/repl-h2h-etcd-2027-01-01.json` (`build` run once at the pin, `check` reports "same") and from `bench/results/repl-h2h-etcd-facts-2027-01-01.json`, which `scripts/repl_h2h_facts.py` derives from that record, not typed. The text above is unchanged (a byte prefix), so its "Results (none yet)" stays as pushed; this is the result. Our rates and every ratio round down, etcd's rates up.

- **Missed: C1, the primary** (P stated 0.42, band 1.2 to 4.0, median 2.2). Not held: this repo's replicated order entry (New limit orders, through the same gRPC client as etcd) against etcd v3.7.5 on a single 4-vCPU runner, one shared virtual disk, loopback (fsync on both: an answer waits for a majority of disks), highest acknowledged writes per second with p99 under 300 ms: under 1.5x etcd's in 10 of 12 run orders (1.18x to 1.61x etcd's, 12 run orders of 6 jobs on 3 CPU models). Beside it: etcd is credited its own benchmark tool's figure in 7 of 12 run orders; client-limited rates at this bound: ours in 11, etcd in 12 of 12 run orders; ours did not hold its highest passing rate for 60 s in 6 of 6 jobs; etcd did not hold its highest passing rate for 60 s in 6 of 6 jobs. Limits: one 4-vCPU runner, shared disk, loopback, C++ against Go, different state machines.
- **Missed: S100** (P stated 0.32, band 0.9 to 4.0, median 2.0). Not held: this repo's replicated order entry (New limit orders, through the same gRPC client as etcd) against etcd v3.7.5 on a single 4-vCPU runner, one shared virtual disk, loopback (fsync on both: an answer waits for a majority of disks), highest acknowledged writes per second with p99 under 100 ms: under 1.5x etcd's in 10 of 12 run orders (1.19x to 1.64x etcd's, 12 run orders of 6 jobs on 3 CPU models). Beside it: etcd is credited its own benchmark tool's figure in 12 of 12 run orders; client-limited rates at this bound: ours in 12, etcd in 12 of 12 run orders; ours did not hold its highest passing rate for 60 s in 6 of 6 jobs; etcd did not hold its highest passing rate for 60 s in 6 of 6 jobs. Limits: one 4-vCPU runner, shared disk, loopback, C++ against Go, different state machines.
- **Missed: S20** (P stated 0.10, band 0 to 2.5, median 0.8). Not held: this repo's replicated order entry (New limit orders, through the same gRPC client as etcd) against etcd v3.7.5 on a single 4-vCPU runner, one shared virtual disk, loopback (fsync on both: an answer waits for a majority of disks), highest acknowledged writes per second with p99 under 20 ms: under 1.5x etcd's in 10 of 12 run orders; every rate etcd failed was client-limited in 2 of 12 run orders, so its capacity is not bounded; ours acknowledged 8,000/s (0.92x to 1.28x etcd's in the 10 run orders with a ratio, 12 run orders of 6 jobs on 3 CPU models). Beside it: etcd is credited its own benchmark tool's figure in 10 of 12 run orders; client-limited rates at this bound: ours in 12, etcd in 12 of 12 run orders; etcd's upper bound was moved past client-limited rates in 2 of 12 run orders; ours did not hold its highest passing rate for 60 s in 6 of 6 jobs; etcd did not hold its highest passing rate for 60 s in 6 of 6 jobs. Limits: one 4-vCPU runner, shared disk, loopback, C++ against Go, different state machines. The 0.92x is a loss: with p99 under 20 ms etcd came out ahead in 2 run orders.
- **Neither side held its own highest passing rate for 60 s** (read after the series, part of no claim):
  - After its ladders each gRPC side ran again for 60 s at its own highest passing rate of the job, two attempts at most; the prediction gave each side 0.6 to hold it in every job, and both failed in 6 of 6.
  - The two sides were offered different rates: ours 21,668 to 45,255/s, etcd 16,000 to 28,100/s.
  - Ours acknowledged 10,052 to 23,843/s and etcd 15,842 to 23,365/s; our worse attempt was below etcd's worse one in 6 of 6 jobs, and our better one below etcd's better one in 3 of 6.
  - Of what it was offered, ours acknowledged 39.2% to 96.9%, and etcd 70.4% to 99.7%.
  - Ours failed 11 of its 12 attempts by acknowledging under 99% of what was offered and 1 by failed requests; etcd failed all 12 of its by failed requests, and the client was late by the client-limited rule at 300 ms in all 12 of those and in 0 of ours.
  - The ratios come from 15 s windows, and this run does not show a lead holding for 60 s.

  | Job, 60 s rungs (each job measured alone) | CPU model | Ours: offered/s | Ours: acknowledged/s, two attempts | etcd: offered/s | etcd: acknowledged/s, two attempts |
  |---|---|---|---|---|---|
  | 1 | EPYC 7763 | 23,629 | 12,279 and 10,556 | 16,708 | 16,553 and 16,318 |
  | 2 | EPYC 7763 | 21,668 | 21,000 and 11,883 | 16,000 | 15,921 and 15,939 |
  | 3 | EPYC 9V45 | 38,055 | 16,053 and 14,936 | 26,908 | 18,918 and 22,305 |
  | 4 | EPYC 7763 | 24,675 | 12,352 and 10,296 | 16,708 | 16,507 and 16,550 |
  | 5 | EPYC 7763 | 22,627 | 10,052 and 16,720 | 16,000 | 15,848 and 15,842 |
  | 6 | Xeon 6975P-C | 45,255 | 23,843 and 18,841 | 28,100 | 23,280 and 23,365 |

- **Our leader changed under load and etcd's did not** (read after the series, part of no claim). The leader changed in 22 of 185 of our gRPC attempts (ladder and 60 s rungs), against 0 of 198 of etcd's and 0 of 101 of ours over binary order entry, 22 of those offered 128,000/s. Of our 22, 21 were on the EPYC 7763 (4 of the 6 jobs), 1 on the EPYC 9V45 and none on the Xeon 6975P-C. All of them came at 20,749/s offered or above (131 attempts) and none at 19,027/s or below (54 attempts), which is a pattern, not a cause. No member died and no correctness check failed in any attempt. An attempt in which the leader changes fails, on both sides. The cause is not established.
- **Held: C2,** through a different client protocol from etcd's gRPC (P stated 0.65, band 1.5 to 8.0, median 3.5). Held: this repo's replicated order entry (New limit orders, through its binary order entry, a different client protocol from etcd's gRPC) against etcd v3.7.5 on a single 4-vCPU runner, one shared virtual disk, loopback (fsync on both: an answer waits for a majority of disks), highest acknowledged writes per second with p99 under 300 ms: at least 4.36x etcd's in every run order (4.36x to 7.66x etcd's, 12 run orders of 6 jobs on 3 CPU models). Beside it: etcd is credited its own benchmark tool's figure in 7 of 12 run orders; client-limited rates at this bound: ours in 3, etcd in 12 of 12 run orders; ours through the gRPC client did not hold its highest passing rate for 60 s in 6 of 6 jobs; etcd did not hold its highest passing rate for 60 s in 6 of 6 jobs. Limits: one 4-vCPU runner, shared disk, loopback, C++ against Go, different state machines. Ours passed 128,000/s in every run order, the top of the ladder, so its side of that ratio is a floor; it has no 60 s rung.
- **Every ratio,** ours over etcd, run order 1 / run order 2, each formed inside one job:

  | Job (each job measured alone) | CPU model | Primary: same gRPC client, p99 under 300 ms | Same gRPC client, p99 under 100 ms | Same gRPC client, p99 under 20 ms | Binary order entry, a different client protocol from etcd's gRPC, p99 under 300 ms |
  |---|---|---|---|---|---|
  | 1 | EPYC 7763 | 1.30x / 1.30x | 1.30x / 1.30x | 1.24x / 1.24x | 7.04x / 7.05x |
  | 2 | EPYC 7763 | 1.19x / 1.22x | 1.19x / 1.22x | 1.09x / 1.07x | 7.35x / 7.25x |
  | 3 | EPYC 9V45 | 1.41x / 1.18x | 1.42x / 1.21x | no ratio / no ratio | 4.75x / 4.55x |
  | 4 | EPYC 7763 | 1.33x / 1.38x | 1.33x / 1.38x | 1.28x / 1.26x | 7.25x / 7.16x |
  | 5 | EPYC 7763 | 1.35x / 1.31x | 1.36x / 1.31x | 0.96x / 0.92x | 7.66x / 7.41x |
  | 6 | Xeon 6975P-C | 1.54x / 1.61x | 1.57x / 1.64x | 1.11x / 1.16x | 4.36x / 4.55x |

- **What was credited.** With p99 under 300 ms ours is credited the rate it acknowledged at its highest passing rung, 20,749 to 45,255/s, and etcd the larger of its lowest failing rate that counts under the client-limited rule and its own benchmark tool's figure, 16,708 to 29,344/s.
- **The mount, which the text above does not say.** The members' files were on ext4. The disk was mounted `nobarrier,data=writeback` in every job, which the prediction did not say: the sync calls are made and waited for, but this run does not show that an acknowledged write would survive a power loss, and that is the same for both sides.
- **The durability check.** Before anything was timed, each side answered 2,000 serial writes in every job. Summed over its three members, ours counted 5,999 to 6,000 syncs and etcd 5,998 to 6,000 by their own counters (5,999 to 6,000 and 6,127 to 6,302 calls seen by strace); the rule asks for at least 4,000. A single member counted 1,998 or 1,999 in some jobs, on both sides; no cause is established for that either.
- **Timers.** Ours ran with `--raft-tick-ms 50`, so a heartbeat every 150 ms and an election after 500 to 850 ms without one (longer when a replica's own loop runs late); etcd ran its defaults, a 100 ms heartbeat and a 1,000 ms election timeout.
- **Scope.** 4 of the 6 jobs ran on one CPU model (EPYC 7763), and through gRPC only the Xeon 6975P-C reached 1.5x. One class of runner, with all six servers and the client on it. Every put wrote a new key. etcd ran its documented defaults apart from the quota flag. The list under "What this is, and what it is not" applies to every line here.
- **Set without data.** The 300, 100 and 20 ms bounds were chosen before any data, and the probabilities were set before #252 and not revised after it. The list of files the two programs are built from was read on macOS.
- **The dispatches,** at the pin tag `repl-h2h-pin` (commit `b3aff701674172ed0fa31238269df5ee630e1aa9`): 6 of the cap of 8, none void, from our side or any other. The series ended at the third CPU model, and that was recorded before any figure was read.

  | # | Offload run | Sent (UTC) | CPU model | Status |
  |---|---|---|---|---|
  | 1 | `53026877667` | 2026-12-31 19:39 | AMD EPYC 7763 64-Core Processor | scored |
  | 2 | `53038444704` | 2026-12-31 21:07 | AMD EPYC 7763 64-Core Processor | scored |
  | 3 | `53043122357` | 2026-12-31 21:44 | AMD EPYC 9V45 96-Core Processor | scored |
  | 4 | `53048067771` | 2026-12-31 22:24 | AMD EPYC 7763 64-Core Processor | scored |
  | 5 | `53052776146` | 2026-12-31 23:04 | AMD EPYC 7763 64-Core Processor | scored |
  | 6 | `53057366482` | 2026-12-31 23:45 | Intel(R) Xeon(R) 6975P-C | scored |

- **Savi has not signed off on the pin.** It was made on the coordinator's word, after an independent verifier's clearance.
- **Eight readings of the rules,** set before the pin because the frozen text does not spell them out: (1) a repeated CPU model is scored and counted like any other job, and adds no model; (2) nothing but 3 CPU models or 8 dispatches ends the series, not a claim already lost; (3) a dispatch that leaves no result file is a void and uses its number; (4) a dispatch the runner service never accepted is not a dispatch; (5) a failed download is fetched again and is not a void; (6) a void that comes from our side is stated in the lead with its dispatch number; (7) between dispatches only void reasons, the CPU model and whether the series has ended are read, with no rate, latency or ratio; (8) the scorer's `build` runs once, after the end, on every folder in dispatch order, and then its `check`.
- **One more unit run after Addendum 2:** 53012821002, rc 0, all 9 records as expected. It times nothing.

## Result addendum 2, 2027-01-01 01:12 UTC: corrections and omissions in the one above

Appended by script after `date -u`, after an independent verifier had read the addendum above. No claim, ratio or rate changes: C1, S100 and S20 missed, neither side held its rate for 60 s, and C2, through a different client protocol from etcd's gRPC, held. The new figures are read from the same record by `scripts/repl_h2h_facts.py build-more` into `bench/results/repl-h2h-etcd-facts-2-2027-01-01.json`, not typed. The record, the first facts file and the text above are unchanged. etcd's share of failed requests and the client's send lag round down.

- **Omitted: how etcd failed its 60 s attempts** (read after the series, part of no claim). Any failed request fails an attempt: etcd's failed requests were 0.38% to 15.03% of what it was offered, and under 1% in 6 of its 12 attempts. The client counts as late when the p99 of its send lag is over 30 ms, a tenth of the bound, read at the upper edge of its histogram bucket; in etcd's 12 attempts that reading was 56.6 ms to 13,958 ms.
- **Can be misread: the leader changes over binary order entry.** "0 of 101 of ours over binary order entry, 22 of those offered 128,000/s" means this: 22 of those 101 attempts were offered 128,000/s. The leader changed in 0 of the 101.
- **Corrected: "One class of runner".** In every job the six servers and the client were on one runner, but the six runners were not one class. 4 of the 6 jobs ran on one CPU model (EPYC 7763), and through gRPC only the Xeon 6975P-C reached 1.5x. Job 6, the one on the Xeon, was also on a different cloud platform: kernel `7.0.0-1021-aws` against `7.0.0-1024-azure` in jobs 1 to 5, a work disk device named `cow-root` against `root`, and 16,077,508 kB of memory against 16,366,600 kB. So the CPU model was not the only difference, and no cause is stated.
- **Omitted: what a sync is on this mount.** With `nobarrier`, ext4 does not ask the device to flush its write cache on a sync (upstream kernel 7.0: its documentation, https://www.kernel.org/doc/html/v7.0/admin-guide/ext4.html, and https://github.com/torvalds/linux/blob/v7.0/fs/ext4/fsync.c), so every ratio here is for such syncs, on both sides. The runners ran distribution builds of 7.0.0, whose source was not read.
- **Omitted: where the eight readings of the rules are recorded.** Their record from before the pin is the lane's ledger, which is not committed.

## Result addendum 3, 2027-01-01 02:58 UTC: what the leader counts above count

Appended by script after `date -u`. No count, claim or verdict changes. The split is read from the same record by `scripts/repl_h2h_facts.py build-leader` into `bench/results/repl-h2h-etcd-facts-3-2027-01-01.json`, not typed; the record, both earlier facts files and the text above are unchanged.

- **Corrected: "Our leader changed under load and etcd's did not" and "The leader changed in 22 of 185 of our gRPC attempts".** The 22 of 185 are the attempts that failed the rule's leader check (read after the series, part of no claim): the same leader, the same term on every member, and no member that saw a leader change. 18 of the 22 had an election (17 on the EPYC 7763, 1 on the EPYC 9V45). In the other 4, all on the EPYC 7763, one follower lost the leader and found the same one again, with no election. The cause is not established for either.
- **How they were told apart.** Every attempt is a fresh cluster, and every one of ours that passed the check ended at term 1. With an election, all three replicas ended at a later term and each had counted a second leader. Without one, all three ended at that first term, which has one leader, and one follower had counted it twice.
- **Both systems count the second kind.** In etcd v3.7.5 a member's `etcd_server_leader_changes_seen_total` goes up when it has a leader other than the one it last held, and it holds none once it has lost its leader (https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/raft.go); its Raft library clears the leader when a follower's election timeout fires, pre-vote included (https://github.com/etcd-io/raft/blob/v3.7.0/raft.go). So a member that loses its leader and hears from it again adds one, as in this repo's `src/server/replica.h`. This was read in the source, not shown by a run.
- **etcd had neither.** In all 198 attempts every member ended at term 2, etcd's first leader's term here, and had seen one leader. The timers differ: ours starts an election after 500 to 850 ms without a heartbeat, etcd after at least 1,000 ms.
