# Prediction: the sleep-paced gRPC client on a quiet M4, judged on response time

Written and pushed before any run of this prediction. The outcome goes in a dated addendum
below; the text above it stays unchanged.

## Disclosure first

- The #3 outcome recorded this client, `cb1sleep`, as a recorded-only arm in its 12 runs
  (`bench/results/m4-3shard-grpc-quiet-20261224.json`, PR 187). Its RTT and response
  figures are public in that outcome, and they were known when this text was written.
- No bound, band or probability here comes from them. Each step below names evidence
  committed before 2026-12-24.

## Why

- The roadmap's single-host gRPC row (3 shards, 50,000 orders/s each, p99 under 1 ms)
  was missed on the M4 on 2026-12-17 and again on 2026-12-24 with the Mac otherwise
  quiet, both times by `cb1conn` (callback API, one connection per shard, spinning
  pacers).
- The 3-runner row that met the target on 2026-12-20 (`grpc-shards-gha-50693803425`) used
  sleeping pacers.
- This is a separate row with its own client. It is never described as the 12-17 row's
  client, and the README shows the two rows side by side.

## The mechanism: what sleep pacing changes

- With `--stream-client callback --stream-channels per-target`, loadgen runs 3 pacer
  threads (one per target). At 150,000/s each starts a write every 20 µs on average.
- `--wait spin` sleeps only when the next send is over 150 µs away (`wait_until` in
  loadgen_main.cpp). At 20 µs gaps the 3 pacers spin without pause.
- `--wait sleep` calls `sleep_until` for every send. A pacer gives up its core between
  wakes, and when it wakes late it starts every write that has come due, in a small
  batch.
- The cell is near saturation by its own work (8.33 to 8.47 of the M4's 10 cores in the
  #3 engine runs). The spinning pacers' cores go back to gRPC's threads and the shards.
  The cost is the kernel's wake-up delay, and writes that start in batches.
- **Where that cost shows:** loadgen stamps RTT at the actual send, so a late wake is not
  in RTT. Response time runs from the intended send, so it carries the late wake. A
  client that moved its wait from the venue into its own schedule would read a lower RTT
  and an unchanged or higher response time.
- So **the primary claim is on response time.** For the spinning client the intended
  and actual send coincide to within its busy-wait, so response time means the same thing
  under both pacings. The README may say "met" only on it.

## Reading a percentile

loadgen keeps RTT and response time in the same histogram type (`LatencyHistogram`, 16
buckets per power of two), and a percentile is its bucket's lower bound. Between 524,288
and 1,048,576 ns a bucket is 32,768 ns wide. So a reported 950,272 ns means under
983,040 ns, which is under 1 ms. 983,040 ns straddles 1 ms, which is not met. More is over.
The bound is the same edge for both measures.

## Run

The #3 run's design unchanged: the same harness, command, clients, ABBA blocks, gate,
quiet record and no-rerun rule (bench/predictions/2026-12-24-m4-grpc-quiet.md), at a
commit a verifier clears. `cb1sleep` is primary and `cb1conn` is the reference in the
same blocks. One HARD window on AC power, queued by the coordinator with Control.

```
python3 scripts/m4_3shard.py --build build --input bench/flow_3m_24sym.bin \
  --out RESULT.json --mode stream --repeat 3 --gate 0.5 --gate-cap-s 600 \
  --client 'cb1conn=--stream-client callback --stream-channels per-target' \
  --client 'cb1sleep=--stream-client callback --stream-channels per-target --wait sleep'
python3 scripts/m4_grpc_sleep_score.py build RESULT.json bench/flow_3m_24sym.bin
```

- **No reruns.** A run that fails the quiet record still counts. If the window ends
  early, the partial result is not scored.
- Recorded per run: as in #3 (loadgen JSON with RTT, response time and
  `max_behind_schedule_ns`, loadgen and shard CPU, foreign and Spotlight CPU, the public
  servers' CPU, replays).

## Claims

Scored by `scripts/m4_grpc_sleep_score.py build|check`, pushed with this file. The run set
must be 3 blocks x 2 clients x 2 arms, or the scorer refuses it. A claim that needs a
figure a run did not record is false.

1. **Sound, every run:** as #3, including its settings check (rate, clients' flags, gate,
   clean tree, run order, the 12-17 input's sha256).
2. **Quiet, every run:** as #3 (the cool-down gate with cpubusy at most 0.5; every
   foreign process under 0.5 core and the foreign total at most 1.0; Spotlight at most
   0.25 core; AC power before and after).
3. **Fair (a void rule).** Needs 1 and 2.
   - Every `cb1sleep` run achieved at least 99% of 150,000/s.
   - In every block and arm, `cb1sleep`'s response p99 is at most `cb1conn`'s in the
     same block and arm.
   - If claim 3 fails, claims 4 to 6 are void, not decided.
4. **The target (primary).** Needs 1 to 3. Every `cb1sleep` engine run's **response
   p99**, from the intended send, reads at most 950,272 ns.
   - 4b (secondary, labelled RTT). Needs 1 to 3. Every `cb1sleep` engine run's RTT p99,
     from the actual send, reads at most 950,272 ns.
5. Needs 1 to 3. Every `cb1sleep` echo run's response p99 reads at most 950,272 ns.
6. **The mechanism.** Needs 1 to 3. In every block and arm, `cb1sleep` used fewer loadgen
   cores than `cb1conn`.

Recorded, in no claim: `max_behind_schedule` per run; each client's median RTT and
response p99; `cb1sleep` over `cb1conn` per block for RTT p99, response p99 and loadgen
cores. Whether `cb1sleep`'s median engine RTT p99 is below `cb1conn`'s is recorded only.

## How sure, from evidence before 2026-12-24

The only committed comparison of sleeping against spinning pacers in this cell, on this
machine, is the 2026-12-17 run (`m4-3shard-grpc-clients-20261217.json`), with one
connection per stream (`cb` against `cbsleep`, same blocks). Sleep over spin, per block
and arm:

| | block 0 | block 1 | block 2 |
|---|---:|---:|---:|
| engine RTT p99 | 0.692 | 1.185 | 0.327 |
| echo RTT p99 | 0.714 | 0.594 | 0.800 |
| engine response p99 | 0.344 | 0.944 | 0.426 |
| echo response p99 | 0.710 | 0.604 | 0.793 |
| engine loadgen cores | 0.876 | 0.837 | 0.912 |
| echo loadgen cores | 0.870 | 0.865 | 0.865 |

- **Claim 3 (fair): about 75%.** Response p99 was lower with sleep in all 6 pairs. The
  per-target client is a different client, and the 12-10 case below shows a sleeping
  client's schedule does add to its response time.
- **Claim 4 (response): about 20%.**
  - The 12-17 `cb1conn` engine response p99s were 1,966,080, 2,097,152 and 2,097,152 ns.
  - To read at most 950,272 ns in every run, sleep would need a response ratio of at most
    0.453 against them. 2 of the 6 ratios above are that low (0.344 and 0.426, both
    engine). The median ratio, 0.657, gives 1.29 to 1.38 ms: over in every run.
  - The cautionary case: on 2026-12-10, on a 4-vCPU EPYC runner
    (`mdidle-ab-gha-48624853220-20261210.json`), a sleeping stream client read RTT p99
    918 µs, under 1 ms, and a median response p99 of 1.03 ms, over it.
- **Claim 4b (RTT): about 55%.** The median of the 6 RTT ratios (0.703) applied to the
  12-17 `cb1conn` engine RTT p99s (1,245,184, 1,179,648 and 1,048,576 ns) gives 0.88,
  0.83 and 0.74 ms, all under the bound. At 0.80 one is over; at 1.185 all are.
- **Claim 5 (echo response): about 10%.** The 12-17 `cb1conn` echo response p99s were
  1,245,184, 3,407,872 and 1,441,792 ns. The worst needs a ratio of 0.279, lower than any
  of the 6.
- **Claim 6: about 80%.** Loadgen cores were lower with sleep in all 6 pairs (0.84 to 0.91
  times).
- The 3-runner row's sleeping client (EPYC 9V45, 4 vCPUs, one shard per runner) read RTT
  p99 221.2 to 524.3 µs and response p99 327.7 to 720.9 µs. It shows the client can read
  under 1 ms on both measures. It carries no number to the M4.

## What would mean what, and the README wording for each

- **Claims 1 to 4 hold:** a new dated row beside the 12-17 row and its 12-24 rerun, which
  stay unchanged: "Single-host gRPC, sleep-paced client (callback API, one connection
  per shard, `--wait sleep`), quiet M4: response p99 from the intended send X to Y µs in
  3 runs, under 1 ms. Met for this client, one machine, client on it, loopback."
- **Claims 1 to 3 and 4b hold, 4 fails:** "Not met with the sleep-paced client: RTT p99
  X to Y µs is under 1 ms, but response p99 from the intended send is X to Y ms. The
  client's late wake-ups carry the difference, so the row is not met."
- **Claims 1 to 3 hold, 4 and 4b fail:** "Not met with the sleep-paced client either:
  response p99 X to Y ms, RTT p99 X to Y ms."
- **Claim 3 fails:** "Void: the sleep-paced client did not keep its schedule as well as
  the spinning one (its response p99 was above the spinning client's in <block, arm>, or
  it fell under 99% of the rate). No latency result for this client."
- **Claim 2 fails:** "Not decided: the Mac was not quiet in <n> of 12 runs (<what, by
  category>)."
- **Claim 1 fails:** "Unsound: <the check that failed>."
- Claim 6 is reported in the outcome either way. It does not change the row's wording.

## Limits, known before

- One machine, over loopback, unreplicated. The client shares the machine with the
  shards. The roadmap means one shard per pod.
- The fairness rule compares two clients in the same blocks. It does not prove either
  free of coordinated omission against an ideal client. Response time from the intended
  send is the instrument for that, and it is the primary claim.
- The quiet record is CPU only. Another process's disk or network activity is not in it
  (on 2026-12-24 another session's 0.05-core job with disk and network writes ran
  through the #3 window).
- macOS's wake-up delay for `sleep_until` is not measured on its own.
- The public demo servers on :8790 (launchd) and :8000 keep running through the lock;
  their CPU is recorded per run.

## Addendum 2026-12-24 (Verifier 2, round 1), before any run

Written after the text above was pushed (at 4be0b554db110be858a5e67d400fbf4fa6fee18c) and
before any run under it. The text above stays as pushed. Where this addendum corrects it,
this addendum holds. Claims 1 to 6, the bound, the odds and the scoring of every claim
are unchanged.

### 1. The mechanism section, corrected against loadgen and the 2026-12-17 file

- **A pacer does not start a write every 20 µs.**
  - loadgen paces each symbol's stream at rate / 24 symbols, which is 6,250/s
    (`per_thread_rate` in loadgen_main.cpp). A pacer's 8 streams have the same intended
    times (`run_stream_pacer`).
  - So each pacer wakes every 160 µs and starts 8 writes.
- **The spinning pacers do not spin without pause.**
  - At 160 µs gaps, `wait_until` sleeps until 100 µs before each tick, then spins the
    last 100 µs.
  - On 2026-12-17, cb1conn's three busiest loadgen threads used 0.60 to 0.71 core each
    in its engine runs, and 0.64 to 0.75 in its echo runs. The JSON records thread
    cores, not thread names.
  - The sleeping client of that night (`cbsleep`, one channel per symbol) used 0.27 to
    0.33 for its three busiest.
  - Sleep pacing gives back about a third of a core per pacer, not three cores.
- **For the spinning client, intended and actual send do not coincide.**
  - A write that comes due while its stream's previous write is still in flight waits
    for it (`writing_` in `CallbackStream`). The response time counts that wait, and the
    RTT does not.
  - On 2026-12-17, cb1conn's engine runs read response p99 1.97 to 2.10 ms against RTT
    p99 1.05 to 1.25 ms, with max behind schedule 10 to 33 ms.
  - The sentence above carried a premise from the coordinator's ruling, and the premise
    was wrong.
  - Response time stays the primary measure, on better ground: it is the only figure
    that counts the wait before the send, for either client.

### 2. README wording for two branches (supersedes the text above for these two)

- **Claims 1 to 3 and 4b hold, 4 fails:** "Not met with the sleep-paced client: RTT p99
  X to Y µs is under 1 ms, but response p99 from the intended send is X to Y ms. The
  difference is the wait from the intended send to the actual send. That wait holds late
  wake-ups and writes queued behind one in flight. The spinning client shows the same
  kind of gap (response p99 X to Y ms against RTT p99 X to Y ms)."
- **Claim 3 fails:** "Void by the frozen fairness rule: the sleep-paced client's response
  p99 was above the spinning client's in block N (<arm>)", followed by the plain reading
  in section 3.

### 3. The fairness rule: frozen, and a void does not hide a result

Claim 3 scores as pushed. Committed before any run:

- **Figures in every branch.** In every branch, void included, the outcome and the README
  row give cb1sleep's and cb1conn's engine response p99 and RTT p99 per run against the
  bound. They also state the plain reading in words, for example: "void by the frozen
  rule; read without it, response p99 was over the bound in 3 of 3".
- **The unvoided reading.** The scorer now emits `unvoided_reading`: claims 4, 4b, 5 and
  6 on the figures alone, with each run's reading against the bound and which of claims
  1 to 3 held. It is this addendum's reading. It is never the verdict, and `claims` and
  `status` are unchanged.
- **Two cases the rule can void:**
  - sleep above spin and over the bound: the plain reading is not met;
  - both under the bound with sleep one bucket higher: the plain reading is met, voided
    by the frozen rule.
- **The 99% floor is weak.** Every run in the #3 record reads 0.9962 of the offered rate,
  for both clients.
- **Tails, recorded.** Response and RTT p99.9 and max are in the harness output already
  (loadgen's `pct()` writes `p999_ns` and `max_ns`). The scorer records them per run for
  both clients under `tails`, in no claim. The harness and the run command are unchanged.

### 4. Disclosure, corrected

- **One figure from tonight is used.** The figure "8.33 to 8.47 of the M4's 10 cores in
  the #3 engine runs" in the mechanism section is from tonight's #3 run. The statement
  that nothing from tonight is used was wrong for it. That figure is used in the
  mechanism text only, and in no bound, band or probability.
- **Where the record is.** The #3 record is
  `bench/results/m4-3shard-grpc-quiet-20261224.json` at PR 187's head,
  fcad27760535d33b10a012b42c659a1b1da954b9, until that PR is on main. This PR merges after
  PR 187.
- **Tonight's record under this scorer: not a result (its quiet claim failed, and it
  predates this prediction).** The design is identical, so the scorer reads that file as
  it stands:

| | reading |
|---|---|
| claim 1 | met |
| claim 2 | not met (block 1 cb1conn engine, Spotlight 0.298 core over the 0.25 limit) |
| claim 3 | not scored (needs 2); its parts: rate kept in 6 of 6 (0.9962), response p99 at most cb1conn's in 6 of 6 (ratios 0.52 to 0.68) |
| claim 4, unvoided | over, undecided, over (1,048,576, 983,040 and 1,114,112 ns) |
| claim 4b, unvoided | under in 3 of 3 (884,736, 786,432 and 884,736 ns) |
| claim 5, unvoided | under in 3 of 3 (851,968, 688,128 and 753,664 ns) |
| claim 6, unvoided | in 6 of 6 (cb1sleep over cb1conn loadgen cores 0.75 to 0.77) |

- **What the author now expects.** The odds above were derived from 2026-12-17 alone, as
  Control required of the bands. With tonight's record known, the author expects claim 4
  not to be met, and claims 4b, 5 and 6 to hold. The bands, the odds as scored and the
  bound do not move.

### 5. Scorer and tests

- `scripts/m4_grpc_sleep_score.py` adds `unvoided_reading` and `tails`. It changes no
  claim.
- A test pins the sha256 of `scripts/m4_grpc_quiet_score.py`, whose claims 1 and 2 this
  scorer imports at run time.
- Tests now pin:
  - the recorded-only fields: `median_ns` per measure and as a median, `max_behind`
    per arm, and `unquiet_runs`;
  - a 13-row file with a doubled cell, which stops this scorer as it stops the #3
    scorer;
  - the unvoided reading in both cases above;
  - tonight's record as quoted here (skipped until the file is on the branch).

### Note 2026-12-24 (Verifier 2, round 2)

- When claim 1 fails, the figures are given as recorded and no plain reading is drawn from them. Unanswered requests are the worst samples and are missing from the histogram. The README words say "from an unsound run". This narrows section 3's "in every branch", and the scorer's `unvoided_reading` then draws nothing (`plain_reading`: "none: from an unsound run, figures as recorded").

### Note 2026-12-24: the #3 record's citation

- PR 187 is merged as 9a25dfc871cefbd86e9c19e455922e4142ac12ed. Section 4 above cites `bench/results/m4-3shard-grpc-quiet-20261224.json` at PR 187's head (fcad27760535d33b10a012b42c659a1b1da954b9). Read it now at main's commit 9a25dfc871cefbd86e9c19e455922e4142ac12ed. The file there is the one this addendum read.

## Addendum, 2026-12-27: harness change before the scored run

- **What changed.** PR 232 changed `free_port()` in `scripts/m4_3shard.py`, the harness this
  prediction runs. The shards' gRPC and binary ports now come from
  `exchange_sdk.ports.free_port()`, through `scripts/auction_ceiling.py`'s loader: a port
  below the kernel's ephemeral range, checked free by binding it, never handed out twice in
  a process. Before, it bound port 0 on 127.0.0.1, read the port and closed the socket. That
  gave a port from the ephemeral range, which anything could take before the shard bound it
  (issue 225). Nothing else in the harness changed: the command, clients, blocks, gate,
  quiet record and scorer are as before.
- **No result records a port.** None of the 50 result files under `bench/results` whose
  names begin `m4`, `trace`, `e2e` or `soak` contains a `127.0.0.1:<port>` address or a
  port-number field (their `targets` fields are counts). The public servers' ports, 8790
  and 8000, are below `free_port()`'s floor of 10000, so neither is ever picked; the harness
  still only reads their state.
- **The scored run uses the changed script.** No pin tag exists for this prediction (the
  repo's five tags are other runs'). The Run section says the run is "at a commit a verifier
  clears", so it will run `scripts/m4_3shard.py` as of main after PR 232, with this
  `free_port()`.
- **No predicted effect.** No band, claim or threshold changes, and neither
  `scripts/m4_grpc_sleep_score.py` nor the sha256-pinned `scripts/m4_grpc_quiet_score.py`
  is touched. The port choice is not expected to change response time or any other timed
  measure. That is an expectation, not a measurement.

### Correction 2026-12-27, to the addendum above

- **The count.** The selection named above is 50 result JSON files. With the one Markdown
  file it also matches (`soak24-memory-attribution-20261207.md`, which holds no port
  either), it is 51 files.
- **The `targets` fields** in those files are counts or null, not only counts. Six e2e
  files have `"targets": null`.
- **"Never picked" has a condition.** It holds where `free_port()`'s floor applies:
  `exchange_sdk/ports.py` searches below the ephemeral range only `if lo > LOWEST + 1000`,
  with `LOWEST = 10000`. Where the ephemeral range starts at or below 11000, `free_port()`
  falls back to a port-0 bind (`os_assigned_port()`). It also falls back if no free port
  turns up below the range. A port-0 bind cannot return a port a running server holds.
  Neither the Mac (the range starts at 49152) nor the Linux runners (32768) take the
  fallback.

## Outcome 2026-12-27: the scored run (one window, no rerun)

The text above is unchanged. Result: `bench/results/m4-3shard-grpc-sleep-20261227.json`,
written by the frozen command and scored by `scripts/m4_grpc_sleep_score.py build` at
ac28499b99133f35c409be7a31e8ca7c4fae72b1 (main after PR 232; the record's
`source_dirty` is false). `check` matches.

- Scorer sha256: `scripts/m4_grpc_sleep_score.py`
  95a67c52d8aa5669b9e950dbc4b5058e51e9d976ec5f2c42c2490adca055191c;
  `scripts/m4_grpc_quiet_score.py`
  65ea124c6ab5739348b52d3a423ab33a608c6969a7ef4a88e1be4e789a0f0bd2, the pinned
  `QUIET_SCORER_SHA256`.
- The input's sha256 is the 12-17 file's (a9961146...a27382ab).
  `settings_mismatch`, `failed_runs` and `missing` are empty.

**Verdict, by the frozen rule:** "Not decided: the Mac was not quiet in 1 of 12 runs (a
system indexing process over its 0.25-core limit)."

- **Claim 2 (quiet): not met, in 1 run of 12.** Block 1, the reference client
  (cb1conn), engine arm: the system indexing category (the record's `spotlight_cores`)
  read 0.337 core against the 0.25 limit. The foreign total was 0.456 core and the
  busiest foreign process 0.335 core, in that category. No recorded field explains the
  rise. The #3 run (2026-12-24) failed its quiet record at the same block and position.
  The other 11 runs were quiet: foreign total 0.09 to 0.242 core, busiest foreign
  process 0.03 to 0.071, indexing category at most 0.02. The cool-down gate was met
  before every run and the Mac was on AC power before and after each.
- **Claim 1 (sound): met.** All 12 runs: 0 errors, 99.62% of 150,000/s, and every engine
  run's shard logs replay to the same events.
- **Claims 3 to 6: not scored.** The scorer's `status` words read "not scored (needs 2)"
  and its booleans read false. "What would mean what" gives the wording above for claim
  2 failing.
- **No second window was taken.** The Run section's rules hold: no rerun, a run that
  fails the quiet record still counts.

**Reported, not scored** (section 3's unvoided reading, never the verdict; the
scorer's `unvoided_reading`, `plain_reading` "drawn"):

| | reading |
|---|---|
| claim 3's parts | rate kept in 6 of 6 (0.9962); cb1sleep's response p99 at most cb1conn's in 6 of 6 (ratios 0.46 to 0.73) |
| claim 4, unvoided | under in 3 of 3 (819,200, 851,968 and 819,200 ns) |
| claim 4b, unvoided | under in 3 of 3 (688,128, 688,128 and 655,360 ns) |
| claim 5, unvoided | under in 3 of 3 (655,360, 655,360 and 720,896 ns) |
| claim 6, unvoided | in 6 of 6 (cb1sleep over cb1conn loadgen cores 0.74 to 0.79) |

- In words: not decided by the frozen rule; read without the quiet claim, cb1sleep's
  engine response p99 was under the 950,272 ns bound in 3 of 3 runs.
- cb1conn in the same blocks, engine: response p99 1,703,936, 1,835,008 and 1,572,864
  ns; RTT p99 1,048,576, 1,048,576 and 983,040 ns. Echo: response p99 1,179,648,
  917,504 and 983,040 ns; RTT p99 753,664, 655,360 and 720,896 ns.
- Recorded in no claim: `max_behind_schedule` 10.59 to 20.85 ms over the 12 runs;
  p99.9 and max per run under `tails`.

**Per run** (cores; "indexing category" is the claim 2 field):

| block | client | arm | response p99 (ns) | RTT p99 (ns) | cool-down cpubusy | foreign total | busiest foreign process | indexing category | quiet |
|---|---|---|---|---|---|---|---|---|---|
| 0 | cb1conn | engine | 1,703,936 | 1,048,576 | 0.5 | 0.16 | 0.046 | 0.019 | yes |
| 0 | cb1conn | echo | 1,179,648 | 753,664 | 0.4 | 0.196 | 0.07 | 0.02 | yes |
| 0 | cb1sleep | echo | 655,360 | 524,288 | 0.3 | 0.143 | 0.059 | 0.008 | yes |
| 0 | cb1sleep | engine | 819,200 | 688,128 | 0.3 | 0.108 | 0.038 | 0.004 | yes |
| 1 | cb1sleep | engine | 851,968 | 688,128 | 0.3 | 0.116 | 0.04 | 0.009 | yes |
| 1 | cb1sleep | echo | 655,360 | 524,288 | 0.3 | 0.106 | 0.034 | 0.002 | yes |
| 1 | cb1conn | echo | 917,504 | 655,360 | 0.3 | 0.097 | 0.035 | 0.004 | yes |
| 1 | cb1conn | engine | 1,835,008 | 1,048,576 | 0.3 | 0.456 | 0.335 | 0.337 | no |
| 2 | cb1conn | engine | 1,572,864 | 983,040 | 0.3 | 0.134 | 0.038 | 0.011 | yes |
| 2 | cb1conn | echo | 983,040 | 720,896 | 0.4 | 0.09 | 0.03 | 0.001 | yes |
| 2 | cb1sleep | echo | 720,896 | 557,056 | 0.3 | 0.242 | 0.071 | 0.006 | yes |
| 2 | cb1sleep | engine | 819,200 | 655,360 | 0.4 | 0.127 | 0.05 | 0.002 | yes |

**The window:**

- **Fresh check at lock time** (07:17:11Z, by category): AC power, battery full, lid
  open, no sleep or wake events that day, cpubusy 0.4, 0.3 and 0.4, no other bench
  lock, no foreign process at 1 GB+ resident or over 20% CPU, no photo-analysis CPU.
- **Public servers:** :8790 and :8000 were listening and left alone. Their CPU was 0.0
  to 0.001 core in every run.
- **HARD lock:** written 07:17Z, deleted 07:26:28Z. The harness ran 07:17:26Z to
  07:22:42Z with rc 0. The lock stayed about 4 min after the run because of the
  poll interval; nothing was timed in that time.
- **Measured processes:** sampled at 07:17:30Z in the first run, the harness, the 3
  shards and loadgen ran at nice 0 (pri 31). The run was started from a foreground
  script, not through guarded.
- **Build:** a fresh detached worktree at ac28499, Release with gRPC (AppleClang
  21.0.0, Homebrew grpc 1.85.4, protobuf 36.2). The input was regenerated by gen-flow
  (`-n 3000000 -k 24 -s 1`) and its sha256 checked before the lock; it sits in the
  worktree as an ignored link, so the tree stayed clean.
- Cool-down waits were 1.4 to 1.5 s.

### Correction 2026-12-27, to the outcome above

The outcome above stays as pushed at 8759d1ef617c0c3b94a03331ac42677649986f49.

- **cb1conn's engine figures against the bound.** Section 3 asks for cb1conn's engine
  response p99 and RTT p99 per run against the bound. The outcome gave the figures with
  no reading. Against the 950,272 ns bound, by the reading rule above:
  - response p99: over in 3 of 3 (1,703,936, 1,835,008 and 1,572,864 ns). This is the
    scorers' `reading` function on each figure; the record stores no response reading
    for cb1conn.
  - RTT p99: over, over and undecided (1,048,576, 1,048,576 and 983,040 ns), as the
    scorer's `rtt_p99_reading` per run. 983,040 ns straddles 1 ms and is not met.
- **The result file.** The outcome says the result was written by the frozen command.
  It is the harness output with the `scored` and `input_detail` fields that `build`
  adds in place, as for #3. The harness output before `build` equals the committed file
  without those two fields.
- **The window record.** The lock's write and delete times and the input's sha256
  check just before the lock were read from the run's console output, not from a
  saved file.
