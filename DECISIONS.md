# Decisions: ITCH feed handler and tick-to-trade path

Design and research choices for the ITCH 5.0 handler (DESIGN.md 19) and the work
that follows it: the queue truth check, the SPSC ring A/B, the tick-to-trade
harness. Each entry gives the default the code uses, the alternatives, why, and a
line for Savi's sign-off. Work proceeds on the defaults; a changed decision gets a
dated note under its entry, not an edit of the original text.

Facts the choices rest on come from the Nasdaq BX TotalView-ITCH 5.0 file of
2019-12-30 (`data/`, not committed), measured by the handler itself
(`itch_handler --facts`, committed as `bench/results/itch-facts-bx-20261224.json`;
the peak from the benchmark JSON):
29,156,757 messages; 7,380 stocks with prices; references from 2 to 89,116,748,
not increasing (4.2M of the 14.0M orders created had a lower reference than the one
before); at most 76,126 orders live at once and none at the end of the day; a
stock's price range over the day is 602 cents at the median and 12,044 at the 99th
percentile, and 14 stocks range over more than 65,536 cents; 78,279 orders (adds and replaces) are priced off the penny.

## D1. Which stocks get a book

- **Default:** every stock in the file (every locate with an add).
- **Alternatives:** a chosen set (`--top N`, `--symbols`), with every other stock's
  book messages counted and not decoded; the 24 stocks the converter covers.
- **Why:** the deliverable is every symbol, and a whole-day number over every stock
  is the honest throughput figure. The chosen-set mode gives a 10-book row of the same
  shape as poenitens-42's cited figure (D10); it is labelled wherever it is used.
- Savi:

## D2. Price levels: sorted vector, not an array by price offset

- **Default:** per side, a sorted vector of {price, level index} with the best price
  at the back. A lookup scans 8 entries from the best end, then bisects.
- **Alternatives:**
  - a dense array by price offset with a bitmap, as the engine's `ArrayLevels`;
  - `std::map` (built: the reference arm);
  - a hash of price to level plus a separately tracked best price.
- **Why:** prices are raw 1/10000 dollars with sub-penny orders, and 14 stocks range
  over more than 65,536 cents in the day (the engine's dense window; 12,044 at the 99th
  percentile). So a per-stock dense array needs a moving
  window and a fallback, which is the complexity a sorted vector avoids. Books are
  shallow and the work sits near the touch, so the scan usually ends within a few
  entries.
- Savi:

## D3. Reference to order: open addressing, sized from a cap

- **Default:**
  - linear probing with Fibonacci hashing and backward-shift deletion (no tombstones);
  - 2^18 slots to start (4 MB), doubled at half load, every doubling counted. The BX
    day never doubles: peak 76,126 live against 131,072 at half load.
- **Alternatives:**
  - a direct array by reference: 89.1M entries, 2.1 GB at 24 B, for 1.8 MB of live orders;
  - identity hashing (`ref & mask`): tried once, informally, on a loaded machine, and
    within the run-to-run spread; it also degrades on patterned references;
  - `std::unordered_map`;
  - sizing from a first pass. That costs a second pass, and a cap does the job,
    because doubling is counted and is 0 on the day.
- **Why:** the live set is small and the references are sparse, so a small table
  stays cache-resident and a direct array would not.
- Savi:

## D4. The order record and queue position

- **Default:**
  - 24-byte pooled orders: price, shares, level, prev, next, locate, side;
  - a LIFO free list, so freed slots are reused while still cached;
  - each level's queue is a doubly linked FIFO in Nasdaq's time priority;
  - queue position (orders and shares ahead) is a walk towards the head;
  - each order's reference sits in a side array, written on add and never read on
    the hot path.
- **Alternatives:**
  - the reference inside the order (32 bytes);
  - running shares-ahead counters per order, which cost O(level) on every
    execution and cancel.
- **Why:** project B needs exact queue position per order, but only when it asks.
  The walk is O(orders ahead), and the hot path stays 24 bytes.
- Savi:

## D5. Untracked stocks are skipped before decoding

- **Default (only when a set is chosen):** a 64 KiB per-locate flag is checked after
  the type count; book messages of other stocks are counted in `untracked`.
- **Alternatives:** decode then drop (what poenitens-42 measured as its next cost).
- **Why:** the locate sits at a fixed offset in every message.
- Savi:

## D6. Input: the whole file in memory before the clock starts

- **Default:** read the file and gunzip it (zlib, optional at build time) into one
  buffer, then time the walk over it.
- **Alternatives:**
  - stream through the decompressor (what the converter does);
  - `mmap` a plain file.
- **Why:** the number should be parsing plus books, not gzip or the disk. A live feed
  has no gzip; the handler's `feed()` already takes arbitrary chunks and leaves a
  partial frame for the caller, which is what the UDP path in step 4 needs.
- Savi:

## D7. Anomalies are counted, never fatal, with the converter's semantics

- **Default:**
  - an unknown type byte or a wrong length is counted and skipped by its framing;
  - unknown and duplicate references, zero-share messages, executions over the
    shares left (clamped), and a locate that is not the order's are counted per type;
  - the duplicate check comes before the zero-share check; a replace onto a live new
    reference is skipped. All of this follows `itch.py`, with these differences:
  - a reference of 0 counts as a duplicate, because it is the table's empty key and
    Nasdaq references start at 1 (the converter accepts it);
  - a replace to 0 shares is `replace_to_zero` here and `zero_shares U` there; the
    cross-check adds the two.
  - The cross-check's anomaly test is one-sided: the converter's count, over its 24
    stocks, must not exceed the handler's over every stock. `cancel_to_zero` and
    `locate_mismatch` have no converter counterpart and are not compared.
- **Alternatives:** fail on the first anomaly (the converter fails on unknown types
  and lengths).
- **Why:** a feed handler must survive a bad message. Strictness belongs to the
  check, and the BX day has none of these anomalies (every counter is 0).
- Savi:

## D8. Cross-check against the converter: summaries at checkpoints, with a queue digest

- **Default:**
  - every 1,000,000 messages and at the end, compare each of the converter's 24
    stocks: live orders, shares and levels per side, best bid and ask, book messages,
    add orders, and a digest over each level's references, shares and queue order;
  - the converter's side is rebuilt from its own live-order dict, whose insertion
    order is the queue order;
  - whole-file per-type counts and timestamps are compared too.
- **Alternatives:**
  - compare only end-of-day counts: vacuous, because every book is empty at the end;
  - replay the converter's records through the engine and compare books: that
    measures the engine's queue disagreement (DESIGN.md 5.6), not the handler.
- **Why:** it compares the state an order-level consumer reads, at points where the
  books are full (27,563 live orders summed over the 30 checkpoints of the BX day),
  and it fails on a swapped queue (`test_the_digest_sees_queue_order`). It refuses a
  vacuous pass: a stock with no add orders, or no live order at any checkpoint, is a
  difference (`test_a_ticker_not_in_the_file_is_not_a_pass`).
- Savi:

## D9. Timing method on the M4

- **Default:**
  - each arm is a fresh process: load, 1 untimed pass, 5 timed whole-day passes;
  - arms alternate per round (vector, map, map, vector, then map, vector, vector, map);
  - the figure is the median of process medians; the noise floor is the spread of
    the process medians;
  - QoS user-interactive, P-core share recorded per pass;
  - start only in a quiet window (1-minute load under 1.5, no foreign 1 GB+
    process), then hold the HARD bench lock for the timed runs alone and run the
    harness at normal priority (`GUARDED_OWNER`); release by `rm`;
  - every process starts after a gate of at most 1.5 busy cores and a 1-minute load
    under 1.5 (120 s cap); load, swap, foreign CPU users, 1 GB+ processes,
    `pmset -g`, power, clamshell and the lock line are recorded before and after;
  - a process is flagged `contended` if the gate was not met or a foreign process
    held half a core or more (or 1 GB+) just before or after it; figures are given
    with and without the flagged processes;
  - the committed JSON keeps counts and the top three processes as categories with
    their CPU share (`CATEGORIES`: claude/session, build/compile, browser, docker/vm,
    system, other), never names, pids or paths, and `pmset`'s sleep-preventing
    processes as a count and categories; the named samples stay in `data/itch/`
    (gitignored). (Control, 2026-12-24: privacy.)
  - (2026-12-24, after Verifier 1 and Verifier 2: the first run held no lock, ran at
    nice 10 and flagged only 1 GB+ processes, so it said 0 contended beside foreign
    full-core processes. It is not committed.)
- **Alternatives:**
  - run without the lock at nice 10 (other lanes keep working, but the numbers are a
    busy desktop's);
  - per-message latency percentiles. The M4's counter ticks every 41.67 ns, longer
    than a message takes, so those wait for the x86 runners' TSC in step 4.
- **Why:** whole-pass throughput is resolvable on this clock, and the per-round
  pairing and both orders guard against drift.
- Savi:

## D10. References for the handler's speed

- **Default:**
  - (a) the Python converter's own `_Converter.consume` on the same day in memory,
    for its 24 stocks (how it is used) and once for every stock;
  - (b) the same handler with `std::map` levels;
  - (c) poenitens-42/cpp-hft-project cited from its README, read 2026-12-24 at commit
    bcaa121: 99.0M msg/s, 10.1 ns/msg over the whole file, "full replay into 10
    books", Nasdaq BX 2020-03-02 (109,386,091 messages), Ryzen 7 7730U, one isolated
    core. The repository has no license, so it is cited, not built, run or vendored,
    and a same-hardware comparison is not possible. Its figure is shown as a cited
    reference with its own conditions, beside this handler's `--top 10` row with its
    conditions (another day, another CPU); no "faster than" and no ratio between them.
- **Why:** (a) is what the handler replaces, (b) isolates the level container, and
  (c) is the best public student figure.
- Savi:

## D11. Data handling

- **Default:**
  - the BX file stays in the gitignored `data/`;
  - committed results carry aggregates only (message counts, timings, equal or not),
    never tickers, per-stock rows or orders (distributions over stocks, such as the
    price-range percentiles, name no stock);
  - per-stock cross-check detail stays in `data/itch/`.
- **Downloads:** Savi's relayed OK of 2026-12-24 covers free sample days from
  emi.nasdaq.com, including runners fetching `20191230.BX_ITCH_50.gz`. Each fetch
  is logged here (name, URL, size, sha256) and checked against the Mac copy's
  sha256 (below). This PR downloads nothing.
- **The Mac copy:** `20191230.BX_ITCH_50.gz`, 390,561,039 bytes, sha256 in
  `bench/results/itch-handler-bx-20261224.json` (`input.sha256`).
- Savi:

## D12. Queue truth check: an observer on the handler, and a reachability join with the engine

- **Default:**
  - `Handler<L, Obs = NoObserver>` calls `before`, `linked` and `exec` on the observer
    behind `if constexpr`; `TruthStudy` (`itch/truth.h`) classes each E and C
    against the handler's queue (DESIGN.md 19.1);
  - `itch-truth` joins the handler's 24-stock execution sequence one to one with
    the converter's takers and the replay's event log, and classes each engine
    disagreement as direct, knock-on (through orders the divergence touched first,
    in event order) or other;
  - committed JSON holds counts only; per-execution rows and the sequence stay in
    `data/itch/`;
  - no prediction file: every figure is an exact count with no pass/fail band, and
    the classes were found on the day they describe. The result is labelled exploratory;
    a confirmatory day waits for a download OK.
- **Alternatives:**
  - (a) a copy of the handler with the study code inline (two handlers to keep in
    step);
  - (b) a runtime callback or virtual observer (a branch or indirect call on the
    timed path);
  - (c) re-running the engine with each order's hidden ranked price restored (ITCH
    carries no such price, so this cannot be built from the feed);
  - (d) pre-registering a band such as "at least 99% of executions on the first
    order" (the figure was already seen in step 1, so a band would not test anything).
- **Why:** the template keeps one handler and leaves the timed code unchanged (the
  same disassembly before and after the change), and the join uses only what the
  feed and the engine's log contain.
- Savi:

## D13. The feed-path ring: the engine's SpscRing, against the strategy inline

- **Default:** the ring arm reuses `exchange::SpscRing` (`src/exchange/handoff.h`:
  fixed slots, Rigtorp-style cached indices on separate cache lines, power-of-two
  capacity, a busy-spinning consumer). The A/B is the strategy inline in the handler
  thread against handler -> ring -> a strategy thread on another physical core.
- **Alternatives:** a new ring written for the feed path; order entry ring vs mutex
  again.
- **Why:** the ring already exists and is tested, and ring vs mutex for order entry
  was measured on 2026-12-08 (`handoff_bench`, Xeon 6975P, ring round trip p50
  1.02 µs); what is new here is the cost of moving the decision off the handler
  thread.
- Savi:

## D14. Stamps and the counter: rdtsc at six points, calibrated per run

- **Default:** `lfence; rdtsc` (`src/itch/tsc.h`) at packet received, message start,
  book updated, decision made, order encoded and order sent; the rate from 5
  windows of 200 ms against `steady_clock` (mean rate, worst-window residual); the
  run records `constant_tsc`, `nonstop_tsc`, `tsc_known_freq` and the clocksource
  and is void without invariant TSC or with a residual above 0.2%. Transport is
  MoldUDP64 over loopback UDP (`src/itch/mold.h`), one packet every 20 µs, whole
  messages up to 1,400 bytes a packet.
- **Alternatives:** `clock_gettime` (slower, coarser on some VMs); `rdtscp`; a NIC
  timestamp (no NIC on a hosted runner); replaying at the file's own timestamps
  (bursts would measure queueing, not the path).
- **Why:** rdtsc is the cheapest stamp with sub-ns resolution and is the instrument
  HFT readers expect; a fixed gap keeps the handler from queueing so each stamp
  pair measures work, not backlog.
- Savi:

## D15. Toy strategy: one stock, one tick inside, cancel-replace

- **Default:** watch the stock with the most adds (chosen in the run, never named);
  on a best bid or ask price change, bid one tick inside if the spread is at least two
  ticks, else join the bid; 100 shares; the first order is new and every later one a
  replace; a 32-byte order sent back over a second UDP socket.
- **Alternatives:** a strategy per stock; a signal model.
- **Why:** its own time is small next to decode and book, so the A/B measures the
  handoff, and it fires 211,221 times on the BX day, enough for a p99.9.
- Savi:

## D16. Runners: offload's ubuntu-latest (26.04), one CPU model per scored run

- **Default:** offload `-L` (`ubuntu-latest` = Ubuntu 26.04), 4 vCPUs as 2 cores x 2
  SMT threads; handler and strategy on different physical cores, the sender and the
  order receiver on the handler core's sibling; the scored model is the first dry
  run's (Xeon Platinum 8370C). Dry runs are synthetic and blind. The rules are in
  `bench/predictions/2026-12-24-itch-t2t.md`.
- **Alternatives:** `ubuntu-24.04` (the proposal above); scoring whichever model
  lands; pooling models.
- **Why:** the hosted fleet mixes models (the dry runs landed on three), and a
  number is only comparable within one model.
- Savi:
- *2026-12-24 (coordinator's ruling, before any BX-day run):* the scored run is the
  first dispatch on any of the three dry-run models (8370C, EPYC 9V45, 6975P-C), the
  model recorded with the result; the scored command gets at most 3 dispatches,
  counting every wrong model and every void (exit 75 is not a dispatch). Addendum
  in `bench/predictions/2026-12-24-itch-t2t.md`.

## D17. Download: the BX day on the runners

- **File:** `20191230.BX_ITCH_50.gz`, from
  `https://emi.nasdaq.com/ITCH/Nasdaq%20BX%20ITCH/20191230.BX_ITCH_50.gz`,
  390,561,039 bytes (HEAD `content-length` on 2026-12-24), sha256
  `b7a56dafeaa8300308e24828b21f5595909b0fff3b5182b5c2f160917f76302f` (the Mac copy's;
  the runner checks its download against it and stops if it differs). Date of the
  OK: 2026-12-24.
- **OK:** Savi: "ya both downloads are good" (relayed by Control, 2026-12-24). It
  covers this one file onto offload runners only; any other day needs its own OK.
- **Handling:** fetched only inside the offload command with a plain HTTPS GET into
  its own empty directory outside the artifact directory, read in place by the
  harness (no extraction, no Python), deleted at the end of the job; never
  committed, never in an artifact or a log; logs and artifacts carry aggregates only.
- Savi:

## D18. The second tick-to-trade prediction: the sender re-anchors, the set widens

- **Default:** the first prediction ended "not measured" (2 dispatches on an EPYC 7763,
  outside its set; 1 void: 3 packets lost in the unscored warm-up after a VM stall).
  A fresh prediction, `bench/predictions/2026-12-24-itch-t2t-2.md`, scored by
  `scripts/itch_t2t_score_2.py`, new dispatches only: the sender re-anchors its
  schedule after a stall of more than 50 gaps (the catch-up burst is not sent; each
  re-anchor recorded); an A/A or scored pass voids over 10 re-anchors or 623 packets
  re-timed; a warm-up loss of at most 6 packets is recorded, not void; the set adds
  the EPYC 7763 and the 9V74 (the dry run of this build landed on it, lossless);
  bands, claims and the 3-dispatch stopping rule unchanged.
- **Alternatives:** an addendum to the first prediction (refused by Control: its
  attempts' figures exist); larger socket buffers instead of re-anchoring (absorbs
  longer stalls but keeps the bursts); keeping the warm-up loss rule.
- **Why:** the loss came from a catch-up burst after a stall, which can hit any pass;
  re-anchoring removes the burst from the measured load, and the caps keep a pass
  that was re-timed enough to move a p99 out of the result. The p99 figures are about
  the scheduled-rate load, not burst handling, and say so.
- Savi:
- *2026-12-24:* rulings by the coordinator and Control, recorded in the prediction.

## D19. Kubernetes, the unreplicated shards: keep the StatefulSet, or per-shard Deployments (proposed, not adopted)

This entry is outside the ITCH handler's scope. It is the one decision the pod-kill
variant run leaves for Savi. Nothing changes until he signs. `k8s/exchange.yaml` stays
the default, and the README's deploy steps use it.

- **Default (unchanged):** the StatefulSet `k8s/exchange.yaml`, 1 CPU request per shard.
  Cold, on a node that has just come up, it missed "every pod kill under 5 s": 10 of 192
  kills took 5 s or more in run 51713681072 (at most 7.187 s), and 6 of 240 in run
  50772755866. After a 30 s node warm-up it met the target, 480 of 480.
- **Proposed alternative:** make `k8s/exchange-deployments.yaml` the default for the
  unreplicated shards. That is one Deployment of one pod per shard, at 500m CPU request
  each, with a NodePort Service `exchange-N` per shard.
- **What the run showed** (`bench/results/podkill-variant-score-51713681072.json`, 8
  runners of three CPU models, kind v0.33.0, one dispatch, scored against
  `bench/predictions/2026-12-25-podkill-deployments.md`; Verifier 1's own score from its
  own download agreed):
  - 192 of 192 kills recovered in under 5 s cold, at most 2.437 s, and first kills at
    most 2.322 s;
  - all 6 primary claims held.
  - The replacement's sandbox started at most 0.905 s after the delete. A StatefulSet's
    replacement waits for the old container's stop to return.
- **What it gives up:**
  - **At most one pod per shard.** For a short time two processes of one shard run at
    once. The Kubernetes documentation (EndpointSlices,
    https://kubernetes.io/docs/concepts/services-networking/endpoint-slices/, read
    2026-12-25) says a deleted pod's endpoint is not removed at once. It is marked
    `terminating` (and so not `ready`), and Service proxies may still route traffic to an
    endpoint that is both `serving` and `terminating` when all available endpoints are
    terminating. That is the state between the delete and the replacement's Ready, so
    connections may still reach the old shard process then. This run did not measure where
    traffic went. The manifest does nothing to prevent
    this (no lock, no shared volume). Each pod has its own emptyDir log directory and its
    own address, so the two share no files and no port. Measured, on 192 kills:
    - by containerd's exit event, the old container outlived the replacement's Ready on
      2 kills, by at most 0.125 s;
    - by the API poll (the old container reported stopped), it did so on 20 kills, by at
      most 2.648 s;
    - the API poll saw every stop after the exit event, by 0.089 to 3.637 s.
    - The bound written before the run is the kubelet's termination start plus the 5 s
      grace period, after the replacement's Ready.
    - **The judgement this entry asks Savi to make:** the proposal holds that the overlap
      is acceptable for today's unreplicated shard, because it restarts with an empty book
      anyway and the two pods share no files or port. It would not be acceptable with a
      shared log, a shared volume or anything that assumes one writer per shard.
  - **Stable pod names.** The shard index moves from the hostname to the args and labels.
    Clients use the Service `exchange-N`, not `exchange-N.exchange`.
  - **CPU per shard.** The request drops from 1 to 500m, so that a replacement fits next
    to the old pod. On a 4-CPU kind node the requests came to 3.95 CPUs with three 1-CPU
    shards (no room for a fourth 1-CPU pod) and 2.45 with three 500m shards. The limit
    stays at 2 CPUs.
- **What stays unmeasured:**
  - a real cluster (GKE, several nodes, image pulls);
  - whether a client ever reaches the old process after the replacement is Ready;
  - a process slower to stop than this shard: in this run, its exit event came a median
    0.039 s after the kubelet's StopContainer call, at most 0.13 s;
  - throughput at load with a 500m request;
  - which component adds the API's lag behind containerd's exit event.
  - The run also cannot say whether the gain comes from the controller kind or from the
    request (claim 5 was secondary; no attribution is made).
- **Never applies to:** `k8s/replicated.yaml`. Raft replicas need their identity and at
  most one pod each, and the replicated shard keeps its StatefulSet whatever is decided
  here.
- **Status:** proposed by the pod-kill lane, 2026-12-25; not adopted.
- Savi:

## D20. md_ws_gateway: a closing connection is closed after 5 s (proposed)

Not an ITCH decision: recorded here because it changes what a deployed binary does by
default.

- **Default:** `md_ws_gateway --close-timeout-ms 5000`. A connection marked closing (a
  slow-consumer cut at `--max-buffer-bytes`, the echo of a client's close frame, a
  socket error) is closed 5 s after it started closing, with whatever is still unsent;
  until then it gets its close frame as soon as the socket takes it. The value 5 s was
  chosen by Control. `--close-timeout-ms 0` turns it off: wait for the close frame
  however long, the behaviour before 2026-12-25.
- **Alternatives:** no limit (a client that never reads again keeps its socket and
  the bytes queued for it until it goes away); closing at once on a cut (a slow
  client that reads again soon never learns why it was dropped).
- **Why:** the cut exists to stop one client holding the gateway's memory, and
  without a limit a client that stops reading for good still holds its socket and
  everything queued before its close frame. A client that reads within 5 s gets every
  frame and the close frame (`tools/tests/test_md_ws_slow_consumer.py`).
- Savi:

## D21. Books: keep the 65,536-order default reserve, or reserve for the expected depth (proposed, not adopted)

The scored ten-shard attempt (`bench/predictions/2026-12-25-tenshard-reserve.md`) runs the
shard with `--initial-orders 524288`. This entry is the decision it leaves for Savi.
Nothing changes until he signs. `BookConfig::initial_orders` stays 65,536, and every
deployment and README figure uses it.

- **Default (unchanged):** 65,536 orders per book. The pool and id map double as a book
  grows, on the binary worker, under `mu_`. On the ten-shard input that means three
  doublings per book inside a 10M-message round, and the ten-shard RTT p99 row is missed
  (62.9 to 218.1 ms, run 50549981570).
- **Proposed alternative:** reserve for the expected depth. Either make 524,288 the
  default, or size it from a deployment's symbols and expected resting orders (a flag the
  k8s manifests set).
- **Cost:** per book, 24 MiB of pool (reserved, touched as used) and 16 MiB of id map
  (touched at start). That is 320 MiB reserved per 8-symbol shard and 3,200 MiB (3.1 GiB)
  across ten, against 40 MiB per shard today. The scored run records RSS and start-up
  time at the reserve; its outcome adds them here.
- **Limits:** a reserve only moves the growth later. A shard that outgrows it doubles
  again, under `mu_`, with the same pause. Chunked or incremental growth would remove the
  pause itself, and is not built.
- **Outcome of the scored run (2026-12-25, run 51776372289 at `tenshard-reserve-pin`,
  `0c1f92f`):** at the reserve, no book grew in any of the 80 books (largest peak 401,724
  resting orders, under 524,288). The largest shard peak RSS was 335,444 kB, and start-up
  took 0.1016 to 0.1026 s. RTT p99 MISSED the 2 ms claim: cell 0's p99 was 113.2 ms, against
  0.26 to 1.38 ms in the other nine cells (cell 0's runner: Xeon Platinum 8370C), so the
  row stays missed with or without the reserve. Result: `bench/results/tenshard-reserve-gha-51776372289.json`.
- **Status:** proposed by the ten-shard lane, 2026-12-25; not adopted.
- Savi:

## D22. The cross-host cell after the connect-first run (record)

The third cross-host prediction (`bench/predictions/2026-12-25-multihost-connect-first.md`)
is scored. This entry records what it leaves; no default changes.

- **Outcome of the scored run (2026-12-25, run 51816551771 at `multihost-connect-first-pin`,
  `d2f3e1d`):** B1, the primary claim, MISSED: RTT p99 was 4.62 to 7.66 ms over the
  tunnel's own p99 against at most 5 ms, over in 5 of 6 rows. Sound met; B2 and B3 met
  (secondary, not the target); the connect fix MISSED on part a (30.9 to 159.4 ms behind
  schedule against at most 50 ms); the diagnostic is void. Pair: AMD EPYC 9V74 client in
  Azure northcentralus, AMD EPYC 9V45 shards in Azure eastus. Result:
  `bench/results/multihost-connect-gha-51816551771-20261225.json`.
- **What stays:** the README's cross-host row stays missed. The prediction allows nothing
  after its scored run, so there is no further attempt under it; a new cross-host run needs
  a fresh prediction.
- **Open:** the client's control socket gives the shard runner 5 s to answer a stop, and
  the traced diagnostic stop took longer, which voided claim 6. A separate change gives that
  reply a longer, still bounded, wait.
- Savi:

## Proposed for the next steps (not built yet)

- **D12, the truth check (step 2):** count executions whose named order is at the
  front of its level and of the best level (`exec_front`, `exec_front_at_best`, already
  counted). Classify the rest by what the book shows at that moment: queue position,
  a level other than the best, an order hit after a replace.
  - *2026-12-24:* built as D12 above. Each execution off the first order is a C
    one cent past the display price at the best level (DESIGN.md 19.1).
- **D13, the ring (step 3):**
  - a single-producer single-consumer ring of fixed-size slots;
  - cached head and tail indices on separate cache lines (Rigtorp-style);
  - power-of-two capacity, the consumer spinning with a pause;
  - A/B against the mutex handoff already in `src/exchange/handoff.h`, with
    p50/p99/p99.9 over interleaved arms in both orders, the prediction pushed first.
  - *2026-12-24:* built as D13 above: the existing ring, against the strategy
    inline; ring vs mutex was already measured.
- **D14, stamps (step 4):** rdtsc at UDP receive, after decode, after the book update,
  after the strategy's decision, after encode, after send. TSC calibrated against
  `steady_clock` over 1 s, and invariant TSC recorded from `/proc/cpuinfo`
  (`constant_tsc nonstop_tsc`).
  - *2026-12-24:* built as D14 above (5 windows of 200 ms).
- **D15, toy strategy (step 4):** quote one tick inside the touch on a book change for
  one stock, with a fixed size and a cancel-replace when the touch moves. Simple
  enough that its own time is small next to decode and book.
  - *2026-12-24:* built as D15 above.
- **D16, runners (step 4):** offload's x86 `ubuntu-24.04` runners, one CPU model
  per run recorded (several models over runs). The real BX day is fetched on the
  runner under D11; the Mac takes the same harness for an M4 row.
  - *2026-12-24:* built as D16 above, on `ubuntu-latest` (26.04); the fetch is D17.
